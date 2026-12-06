from pyspark.sql import SparkSession
from pyspark.sql.functions import col


SILVER_PATH = "/app/data/silver/github_events_hudi"
REPO_STATS_PATH = "/app/data/gold/github_repo_stats_hudi"
HOURLY_ACTIVITY_PATH = "/app/data/gold/github_hourly_activity_hudi"


def write_gold_table(dataframe, path, table_name, record_key):
    """Reconstruire une table Gold Hudi non partitionnée."""
    (
        dataframe.write.format("hudi")
        .option("hoodie.table.name", table_name)
        .option("hoodie.datasource.write.recordkey.field", record_key)
        .option(
            "hoodie.datasource.write.keygenerator.class",
            "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        )
        .option("hoodie.datasource.write.operation", "bulk_insert")
        .mode("overwrite")
        .save(path)
    )


def main():
    spark = (
        SparkSession.builder
        .appName("GitHub Gold Analytics")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Lire les événements Silver pour les interroger avec Spark SQL.
        silver_events = spark.read.format("hudi").load(SILVER_PATH)
        silver_events.createOrReplaceTempView("github_events_silver")

        # Calculer une ligne de statistiques par dépôt.
        repo_stats = spark.sql("""
            SELECT
                repo_name,
                COUNT(*) AS event_count,
                COUNT_IF(event_type = 'PushEvent') AS push_count,
                COUNT_IF(event_type = 'PullRequestEvent')
                    AS pull_request_event_count,
                COUNT_IF(event_type = 'IssuesEvent') AS issue_event_count,
                COUNT(DISTINCT actor_login) AS distinct_actor_count
            FROM github_events_silver
            GROUP BY repo_name
        """)

        write_gold_table(
            repo_stats, REPO_STATS_PATH, "github_repo_stats", "repo_name"
        )

        # Calculer une ligne par heure UTC, tous dépôts confondus.
        hourly_activity = spark.sql("""
            SELECT
                DATE_TRUNC('hour', event_ts) AS event_hour,
                COUNT(*) AS event_count,
                COUNT_IF(event_type = 'PushEvent') AS push_count,
                COUNT_IF(event_type = 'PullRequestEvent')
                    AS pull_request_event_count,
                COUNT_IF(event_type = 'IssuesEvent') AS issue_event_count
            FROM github_events_silver
            GROUP BY DATE_TRUNC('hour', event_ts)
        """)

        # Utiliser une clé texte pour Hudi et garder event_hour en timestamp.
        hourly_with_key = hourly_activity.withColumn(
            "event_hour_key", col("event_hour").cast("string")
        )

        write_gold_table(
            hourly_with_key,
            HOURLY_ACTIVITY_PATH,
            "github_hourly_activity",
            "event_hour_key",
        )

        # Relire les résultats depuis Gold pour vérifier les écritures.
        saved_stats = spark.read.format("hudi").load(REPO_STATS_PATH)
        saved_hourly = spark.read.format("hudi").load(HOURLY_ACTIVITY_PATH)

        print("\n========== STATISTIQUES PAR DÉPÔT ==========")
        print(f"Table : {REPO_STATS_PATH}")
        print(f"Dépôts enregistrés dans Gold : {saved_stats.count()}")
        print("\nTop 10 des dépôts par nombre de pushs :")
        (
            saved_stats.filter(col("push_count") > 0)
            .select("repo_name", "push_count")
            .orderBy(col("push_count").desc(), col("repo_name").asc())
            .show(10, truncate=False)
        )

        print("\n========== ACTIVITÉ PAR HEURE (UTC) ==========")
        print(f"Table : {HOURLY_ACTIVITY_PATH}")
        (
            saved_hourly.select(*hourly_activity.columns)
            .orderBy("event_hour")
            .show(truncate=False)
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()