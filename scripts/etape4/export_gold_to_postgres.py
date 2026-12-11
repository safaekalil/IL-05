"""Export des tables Gold de l'etape 3 vers PostgreSQL (zone de service).

Superset ne sait pas lire directement des fichiers Parquet ou Hudi dans
MinIO. Ce job Spark lit donc les tables Gold produites par l'etape 3
(s3a://github-lakehouse/gold/etape3/) et les recopie dans la base
PostgreSQL "il05_gold", que Superset interroge en SQL.

Chaque table est d'abord chargee dans une table temporaire, puis
remplacee en une seule transaction : le tableau de bord ne voit jamais
une table a moitie chargee.
"""
import os
import sys
import time
from datetime import date, datetime
from decimal import Decimal

# Spark renvoie des dates "naives" dans le fuseau du driver : on fixe UTC.
os.environ["TZ"] = "UTC"
time.tzset()

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from psycopg2 import sql  # noqa: E402
from psycopg2.extras import execute_values  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from il05_config import (  # noqa: E402
    EXPORTED_TABLES,
    GOLD_ETAPE3_PATH,
    connect_gold_db,
    write_report,
)

BATCH_SIZE = 5000


def create_session():
    builder = SparkSession.builder.appName("IL05-Etape4-Export-Gold")
    builder = builder.config("spark.sql.session.timeZone", "UTC")

    if GOLD_ETAPE3_PATH.startswith("s3a://"):
        configs = {
            "spark.hadoop.fs.s3a.endpoint": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
            "spark.hadoop.fs.s3a.access.key": os.environ["AWS_ACCESS_KEY_ID"],
            "spark.hadoop.fs.s3a.secret.key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
            "spark.hadoop.fs.s3a.aws.credentials.provider":
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            "spark.hadoop.fs.s3a.endpoint.region": "us-east-1",
        }
        for key, value in configs.items():
            builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ----------------------------------------------
# Correspondance des types Spark -> PostgreSQL
# ----------------------------------------------

def postgres_type(data_type):
    if isinstance(data_type, T.StringType):
        return "TEXT"
    if isinstance(data_type, (T.ByteType, T.ShortType, T.IntegerType)):
        return "INTEGER"
    if isinstance(data_type, T.LongType):
        return "BIGINT"
    if isinstance(data_type, T.FloatType):
        return "REAL"
    if isinstance(data_type, T.DoubleType):
        return "DOUBLE PRECISION"
    if isinstance(data_type, T.DecimalType):
        return f"NUMERIC({data_type.precision},{data_type.scale})"
    if isinstance(data_type, T.BooleanType):
        return "BOOLEAN"
    if isinstance(data_type, (T.TimestampType, T.TimestampNTZType)):
        return "TIMESTAMP"
    if isinstance(data_type, T.DateType):
        return "DATE"
    # Tableaux, structures, vecteurs : stockes en texte.
    return "TEXT"


def to_python(value):
    if value is None or isinstance(
        value, (str, int, float, bool, Decimal, datetime, date)
    ):
        return value
    return str(value)


# ----------------------------------------------
# Export d'une table
# ----------------------------------------------

def export_table(spark, conn, source, target, keys):
    df = spark.read.parquet(GOLD_ETAPE3_PATH.rstrip("/") + "/" + source)
    df = df.select([c for c in df.columns if not c.startswith("_hoodie_")])

    missing = [k for k in keys if k not in df.columns]
    if missing:
        raise RuntimeError(f"{source} : colonnes cle absentes {missing}")

    columns = [(f.name.lower(), postgres_type(f.dataType)) for f in df.schema.fields]
    staging = target + "__staging"

    with conn.cursor() as cur:
        cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(staging)))
        cur.execute(
            sql.SQL("CREATE TABLE {} ({})").format(
                sql.Identifier(staging),
                sql.SQL(", ").join(
                    sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(kind))
                    for name, kind in columns
                ),
            )
        )

        insert = sql.SQL("INSERT INTO {} ({}) VALUES %s").format(
            sql.Identifier(staging),
            sql.SQL(", ").join(sql.Identifier(name) for name, _ in columns),
        ).as_string(conn)

        rows = 0
        batch = []
        for row in df.toLocalIterator():
            batch.append(tuple(to_python(v) for v in row))
            if len(batch) >= BATCH_SIZE:
                execute_values(cur, insert, batch, page_size=BATCH_SIZE)
                rows += len(batch)
                batch = []
        if batch:
            execute_values(cur, insert, batch, page_size=BATCH_SIZE)
            rows += len(batch)

        if rows == 0:
            raise RuntimeError(f"{source} : table Gold vide")

        # La cle primaire garantit l'absence de doublons cote restitution.
        cur.execute(
            sql.SQL("ALTER TABLE {} ADD PRIMARY KEY ({})").format(
                sql.Identifier(staging),
                sql.SQL(", ").join(sql.Identifier(k) for k in keys),
            )
        )
        cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(target)))
        cur.execute(
            sql.SQL("ALTER TABLE {} RENAME TO {}").format(
                sql.Identifier(staging), sql.Identifier(target)
            )
        )
        cur.execute(
            sql.SQL("ALTER INDEX {} RENAME TO {}").format(
                sql.Identifier(staging + "_pkey"), sql.Identifier(target + "_pkey")
            )
        )
        cur.execute(
            sql.SQL("COMMENT ON TABLE {} IS %s").format(sql.Identifier(target)),
            [f"Copie de gold/etape3/{source} (exportee par l'etape 4)"],
        )

    conn.commit()
    return {"source": source, "rows": rows, "columns": [name for name, _ in columns]}


def write_export_log(conn, tables):
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS gold_export_log (
                exported_at TIMESTAMP NOT NULL,
                table_name  TEXT      NOT NULL,
                source      TEXT      NOT NULL,
                row_count   BIGINT    NOT NULL
            )
            """
        )
        now = datetime.utcnow()
        execute_values(
            cur,
            "INSERT INTO gold_export_log (exported_at, table_name, source, row_count) VALUES %s",
            [(now, name, info["source"], info["rows"]) for name, info in tables.items()],
        )
    conn.commit()


def main():
    spark = create_session()
    conn = connect_gold_db()
    tables = {}

    try:
        for source, (target, keys) in EXPORTED_TABLES.items():
            info = export_table(spark, conn, source, target, keys)
            tables[target] = info
            print(f"[OK] {source} -> {target} : {info['rows']} lignes")

        write_export_log(conn, tables)
    except Exception:
        conn.rollback()
        write_report("export_report.json", {"status": "FAIL", "tables": tables})
        raise
    finally:
        conn.close()
        spark.stop()

    write_report(
        "export_report.json",
        {"status": "PASS", "source": GOLD_ETAPE3_PATH, "tables": tables},
    )
    print(f"PASS : {len(tables)} tables Gold exportees vers PostgreSQL")


if __name__ == "__main__":
    main()
