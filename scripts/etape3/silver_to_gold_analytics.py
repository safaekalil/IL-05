import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    lower,
    regexp_extract,
    when,
    coalesce,
    lit,
    count,
    countDistinct,
    sum as spark_sum,
    min as spark_min,
    max as spark_max,
    hour,
    to_date,
    sha2,
    concat_ws,
    current_timestamp,
    row_number,
    desc
)
from pyspark.sql.window import Window


# ============================================================
# 1. CONFIGURATION
# ============================================================

SILVER_PATH = (
    "s3a://github-lakehouse/silver/github_events_hudi/"
)

HISTORICAL_PATH = (
    "s3a://github-lakehouse/silver/repository_languages_historical/"
)

GOLD_CONTRIBUTOR_PATH = (
    "s3a://github-lakehouse/gold/github_activity_by_contributor/"
)

GOLD_REPOSITORY_PATH = (
    "s3a://github-lakehouse/gold/github_activity_by_repository/"
)

GOLD_LANGUAGE_HOUR_PATH = (
    "s3a://github-lakehouse/gold/github_activity_by_language_hour/"
)

HUDI_JAR = (
    "/root/.ivy2/jars/"
    "org.apache.hudi_hudi-spark3.5-bundle_2.12-1.0.2.jar"
)


# ============================================================
# 2. CREATION DE LA SESSION SPARK
# ============================================================

def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("IL05-Silver-To-Gold-Analytics")

        # Hudi
        .config("spark.jars", HUDI_JAR)
        .config(
            "spark.serializer",
            "org.apache.spark.serializer.KryoSerializer"
        )
        .config(
            "spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog"
        )

        # MinIO / S3A
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            os.environ.get(
                "MINIO_ENDPOINT",
                "http://minio:9000"
            )
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.environ.get("AWS_ACCESS_KEY_ID")
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.environ.get("AWS_SECRET_ACCESS_KEY")
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false"
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint.region",
            "us-east-1"
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


# ============================================================
# 3. LECTURE ET VALIDATION DE SILVER
# ============================================================

def read_silver(spark):

    print("\n[1] Lecture de Silver Hudi...")

    silver = (
        spark.read
        .format("hudi")
        .load(SILVER_PATH)
    )

    required_columns = [
        "event_id",
        "event_type",
        "repo_name",
        "actor_login",
        "event_ts",
        "event_date"
    ]

    missing = [
        c for c in required_columns
        if c not in silver.columns
    ]

    if missing:
        raise ValueError(
            f"Colonnes manquantes dans Silver : {missing}"
        )

    silver = silver.dropDuplicates(["event_id"])

    total = silver.count()

    print(f"Nombre d'événements Silver : {total}")

    if total == 0:
        raise ValueError("La table Silver est vide.")

    silver.groupBy("event_type").count().show()

    return silver, total


# ============================================================
# 4. ENRICHISSEMENT DES LANGAGES
# ============================================================

def enrich_languages(spark, silver):

    print("\n[2] Enrichissement des langages...")

    historical = (
        spark.read
        .parquet(HISTORICAL_PATH)
    )

    print("Schéma des langages historiques :")
    historical.printSchema()

    # Détection du nom de la colonne de langage
    language_candidates = [
        "primary_language",
        "historical_language",
        "language",
        "repo_language"
    ]

    language_column = next(
        (
            c for c in language_candidates
            if c in historical.columns
        ),
        None
    )

    if language_column is None:
        raise ValueError(
            "Impossible de trouver la colonne du langage "
            "dans le fichier historique."
        )

    if "repo_name" not in historical.columns:
        raise ValueError(
            "La colonne repo_name est absente "
            "du fichier historique."
        )

    # Clé de rapprochement par nom du dépôt
    historical = historical.withColumn(
        "repo_key",
        lower(
            trim(
                regexp_extract(
                    col("repo_name"),
                    r"^([^/]+/[^/]+)$",
                    1
                )
            )
        )
    )

    historical = historical.select(
        "repo_key",
        col(language_column).alias("historical_language")
    )

    # Une seule ligne historique par repo_key
    historical = historical.filter(
        col("repo_key").isNotNull()
        & (trim(col("repo_key")) != "")
    )

    historical = historical.dropDuplicates(["repo_key"])

    silver = silver.withColumn(
        "repo_key",
        lower(
            trim(
                regexp_extract(
                    col("repo_name"),
                    r"^([^/]+/[^/]+)$",
                    1
                )
            )
        )
    )

    before_join = silver.count()

    enriched = silver.join(
        historical,
        on="repo_key",
        how="left"
    )

    after_join = enriched.count()

    if before_join != after_join:
        raise ValueError(
            "Le nombre d'événements a changé après le JOIN."
        )

    # Priorité au langage observé dans Silver,
    # puis au langage historique, sinon Unknown.
    if "repo_language_observed" in enriched.columns:

        enriched = enriched.withColumn(
            "language",
            when(
                col("repo_language_observed").isNotNull()
                & (
                    trim(col("repo_language_observed")) != ""
                ),
                trim(col("repo_language_observed"))
            ).otherwise(
                when(
                    col("historical_language").isNotNull()
                    & (
                        trim(col("historical_language")) != ""
                    ),
                    trim(col("historical_language"))
                ).otherwise(lit("Unknown"))
            )
        )

    else:

        enriched = enriched.withColumn(
            "language",
            when(
                col("historical_language").isNotNull()
                & (
                    trim(col("historical_language")) != ""
                ),
                trim(col("historical_language"))
            ).otherwise(lit("Unknown"))
        )

    print("Répartition des sources de langage :")

    enriched.groupBy("language").agg(
        count("*").alias("total_events")
    ).orderBy(
        desc("total_events")
    ).show(20, truncate=False)

    print(
        f"Événements avant JOIN : {before_join}"
    )
    print(
        f"Événements après JOIN : {after_join}"
    )

    return enriched


# ============================================================
# 5. FONCTION DE VALIDATION GOLD
# ============================================================

def validate_gold(
    gold,
    expected_total,
    key_column,
    label
):

    print(f"\nValidation : {label}")

    total = gold.agg(
        spark_sum("total_events").alias("total")
    ).first()["total"]

    unique_ids = gold.select(
        countDistinct("gold_id")
    ).first()[0]

    total_rows = gold.count()

    null_keys = gold.filter(
        col(key_column).isNull()
        | (trim(col(key_column).cast("string")) == "")
    ).count()

    print(f"Nombre de lignes Gold : {total_rows}")
    print(f"Événements Gold       : {total}")
    print(f"Événements Silver     : {expected_total}")
    print(f"Identifiants uniques  : {unique_ids}")
    print(f"Clés NULL             : {null_keys}")

    if total != expected_total:
        raise ValueError(
            f"Échec : total Gold différent de Silver pour {label}"
        )

    if unique_ids != total_rows:
        raise ValueError(
            f"Échec : gold_id dupliqué dans {label}"
        )

    if null_keys != 0:
        raise ValueError(
            f"Échec : clés NULL dans {label}"
        )

    print(f"VALIDATION {label} : REUSSIE")


# ============================================================
# 6. ECRITURE D'UNE TABLE GOLD HUDI
# ============================================================

def write_gold_hudi(
    dataframe,
    path,
    table_name
):

    print(f"\nÉcriture Hudi : {table_name}")

    output = dataframe.withColumn(
        "processing_ts",
        current_timestamp()
    )

    (
        output.write
        .format("hudi")
        .option("hoodie.table.name", table_name)
        .option(
            "hoodie.datasource.write.table.type",
            "COPY_ON_WRITE"
        )
        .option(
            "hoodie.datasource.write.operation",
            "upsert"
        )
        .option(
            "hoodie.datasource.write.recordkey.field",
            "gold_id"
        )
        .option(
            "hoodie.datasource.write.precombine.field",
            "processing_ts"
        )
        .option(
            "hoodie.datasource.write.keygenerator.class",
            "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
        )
        .mode("append")
        .save(path)
    )

    print(f"Table écrite : {path}")


# ============================================================
# 7. GOLD 3 : ACTIVITE PAR CONTRIBUTEUR
# ============================================================

def create_gold_contributors(silver):

    print("\n[3] Gold : Activité par contributeur")

    gold = silver.groupBy(
        "actor_login"
    ).agg(

        count("*").alias("total_events"),

        countDistinct(
            "repo_name"
        ).alias("distinct_repositories"),

        spark_sum(
            when(
                col("event_type") == "PushEvent",
                1
            ).otherwise(0)
        ).alias("push_events"),

        spark_sum(
            when(
                col("event_type") == "PullRequestEvent",
                1
            ).otherwise(0)
        ).alias("pull_request_events"),

        spark_sum(
            when(
                col("event_type") == "IssuesEvent",
                1
            ).otherwise(0)
        ).alias("issues_events"),

        countDistinct(
            "event_date"
        ).alias("active_days"),

        spark_min(
            "event_ts"
        ).alias("first_event_ts"),

        spark_max(
            "event_ts"
        ).alias("last_event_ts")
    )

    gold = gold.withColumn(
        "gold_id",
        sha2(col("actor_login"), 256)
    )

    # Classement des contributeurs
    ranking_window = Window.orderBy(
        desc("total_events"),
        col("actor_login")
    )

    gold = gold.withColumn(
        "contributor_rank",
        row_number().over(ranking_window)
    )

    gold = gold.select(
        "gold_id",
        "contributor_rank",
        "actor_login",
        "total_events",
        "distinct_repositories",
        "active_days",
        "push_events",
        "pull_request_events",
        "issues_events",
        "first_event_ts",
        "last_event_ts"
    )

    return gold


# ============================================================
# 8. GOLD 4 : CLASSEMENT DES DEPOTS
# ============================================================

def create_gold_repositories(silver):

    print("\n[4] Gold : Classement des dépôts")

    gold = silver.groupBy(
        "repo_name"
    ).agg(

        count("*").alias("total_events"),

        countDistinct(
            "actor_login"
        ).alias("distinct_contributors"),

        spark_sum(
            when(
                col("event_type") == "PushEvent",
                1
            ).otherwise(0)
        ).alias("push_events"),

        spark_sum(
            when(
                col("event_type") == "PullRequestEvent",
                1
            ).otherwise(0)
        ).alias("pull_request_events"),

        spark_sum(
            when(
                col("event_type") == "IssuesEvent",
                1
            ).otherwise(0)
        ).alias("issues_events"),

        countDistinct(
            "event_date"
        ).alias("active_days"),

        spark_min(
            "event_ts"
        ).alias("first_event_ts"),

        spark_max(
            "event_ts"
        ).alias("last_event_ts")
    )

    gold = gold.withColumn(
        "gold_id",
        sha2(col("repo_name"), 256)
    )

    # Classement des dépôts par nombre d'événements
    ranking_window = Window.orderBy(
        desc("total_events"),
        col("repo_name")
    )

    gold = gold.withColumn(
        "repository_rank",
        row_number().over(ranking_window)
    )

    gold = gold.select(
        "gold_id",
        "repository_rank",
        "repo_name",
        "total_events",
        "distinct_contributors",
        "active_days",
        "push_events",
        "pull_request_events",
        "issues_events",
        "first_event_ts",
        "last_event_ts"
    )

    return gold


# ============================================================
# 9. GOLD 5 : ACTIVITE PAR LANGAGE ET PAR HEURE
# ============================================================

def create_gold_language_hour(enriched):

    print(
        "\n[5] Gold : Activité par langage et par heure"
    )

    prepared = (
        enriched
        .withColumn(
            "event_hour",
            hour(col("event_ts"))
        )
        .withColumn(
            "event_date",
            to_date(col("event_ts"))
        )
    )

    gold = prepared.groupBy(
        "language",
        "event_date",
        "event_hour"
    ).agg(

        count("*").alias("total_events"),

        spark_sum(
            when(
                col("event_type") == "PushEvent",
                1
            ).otherwise(0)
        ).alias("push_events"),

        spark_sum(
            when(
                col("event_type") == "PullRequestEvent",
                1
            ).otherwise(0)
        ).alias("pull_request_events"),

        spark_sum(
            when(
                col("event_type") == "IssuesEvent",
                1
            ).otherwise(0)
        ).alias("issues_events"),

        countDistinct(
            "repo_name"
        ).alias("distinct_repositories"),

        countDistinct(
            "actor_login"
        ).alias("distinct_contributors")
    )

    gold = gold.withColumn(
        "gold_id",
        sha2(
            concat_ws(
                "|",
                col("language"),
                col("event_date").cast("string"),
                col("event_hour").cast("string")
            ),
            256
        )
    )

    gold = gold.select(
        "gold_id",
        "language",
        "event_date",
        "event_hour",
        "total_events",
        "push_events",
        "pull_request_events",
        "issues_events",
        "distinct_repositories",
        "distinct_contributors"
    )

    return gold


# ============================================================
# 10. VERIFICATION APRES ECRITURE
# ============================================================

def verify_gold(
    spark,
    path,
    expected_total,
    table_name
):

    print(f"\nVérification Hudi : {table_name}")

    result = (
        spark.read
        .format("hudi")
        .load(path)
    )

    result_total = result.agg(
        spark_sum("total_events")
    ).first()[0]

    print(f"Lignes Hudi : {result.count()}")
    print(f"Événements  : {result_total}")

    if result_total != expected_total:
        raise ValueError(
            f"Vérification Hudi échouée : {table_name}"
        )

    print(f"VERIFICATION {table_name} : REUSSIE")

    return result


# ============================================================
# 11. MAIN
# ============================================================

def main():

    spark = create_spark_session()

    try:

        # Lecture Silver
        silver, silver_count = read_silver(spark)

        # Enrichissement des langages
        enriched = enrich_languages(
            spark,
            silver
        )

        # ----------------------------------------------------
        # GOLD 3 : CONTRIBUTEURS
        # ----------------------------------------------------

        gold_contributors = create_gold_contributors(
            silver
        )

        validate_gold(
            gold_contributors,
            silver_count,
            "actor_login",
            "GOLD CONTRIBUTEURS"
        )

        write_gold_hudi(
            gold_contributors,
            GOLD_CONTRIBUTOR_PATH,
            "github_activity_by_contributor"
        )

        contributors_result = verify_gold(
            spark,
            GOLD_CONTRIBUTOR_PATH,
            silver_count,
            "GOLD CONTRIBUTEURS"
        )

        print("\nTop 20 contributeurs :")

        contributors_result.orderBy(
            "contributor_rank"
        ).select(
            "contributor_rank",
            "actor_login",
            "total_events",
            "distinct_repositories",
            "active_days",
            "push_events",
            "pull_request_events"
        ).show(20, truncate=False)

        # ----------------------------------------------------
        # GOLD 4 : CLASSEMENT DES DEPOTS
        # ----------------------------------------------------

        gold_repositories = create_gold_repositories(
            silver
        )

        validate_gold(
            gold_repositories,
            silver_count,
            "repo_name",
            "GOLD DEPOTS"
        )

        write_gold_hudi(
            gold_repositories,
            GOLD_REPOSITORY_PATH,
            "github_activity_by_repository"
        )

        repositories_result = verify_gold(
            spark,
            GOLD_REPOSITORY_PATH,
            silver_count,
            "GOLD DEPOTS"
        )

        print("\nTop 20 dépôts :")

        repositories_result.orderBy(
            "repository_rank"
        ).select(
            "repository_rank",
            "repo_name",
            "total_events",
            "distinct_contributors",
            "active_days",
            "push_events",
            "pull_request_events",
            "issues_events"
        ).show(20, truncate=False)

        # ----------------------------------------------------
        # GOLD 5 : LANGAGE ET HEURE
        # ----------------------------------------------------

        gold_language_hour = create_gold_language_hour(
            enriched
        )

        validate_gold(
            gold_language_hour,
            silver_count,
            "language",
            "GOLD LANGAGE HEURE"
        )

        write_gold_hudi(
            gold_language_hour,
            GOLD_LANGUAGE_HOUR_PATH,
            "github_activity_by_language_hour"
        )

        language_hour_result = verify_gold(
            spark,
            GOLD_LANGUAGE_HOUR_PATH,
            silver_count,
            "GOLD LANGAGE HEURE"
        )

        print("\nActivité par langage et par heure :")

        language_hour_result.orderBy(
            "language",
            "event_date",
            "event_hour"
        ).select(
            "language",
            "event_date",
            "event_hour",
            "total_events",
            "push_events",
            "pull_request_events",
            "issues_events"
        ).show(30, truncate=False)

        # ----------------------------------------------------
        # FIN
        # ----------------------------------------------------

        print("\n" + "=" * 65)
        print("SUCCES : LES TROIS TABLES GOLD SONT CREEES")
        print("=" * 65)

        print("GOLD 3 : Activité par contributeur")
        print(GOLD_CONTRIBUTOR_PATH)

        print("\nGOLD 4 : Classement des dépôts")
        print(GOLD_REPOSITORY_PATH)

        print("\nGOLD 5 : Activité par langage et par heure")
        print(GOLD_LANGUAGE_HOUR_PATH)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()