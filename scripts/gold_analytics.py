from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, lit, sum as spark_sum, trim


SILVER_PATH = "/app/data/silver/github_events_hudi"
REPO_LANGUAGES_PATH = "/app/data/repo_languages.csv"

REPO_STATS_PATH = "/app/data/gold/github_repo_stats_hudi"
HOURLY_ACTIVITY_PATH = "/app/data/gold/github_hourly_activity_hudi"
LANGUAGE_STATS_PATH = "/app/data/gold/github_language_stats_hudi"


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
        silver_events = spark.read.format("hudi").load(SILVER_PATH)
        silver_events.createOrReplaceTempView("github_events_silver")

        # Lire les métadonnées et écarter les langages vides.
        repo_languages = (
            spark.read.option("header", True)
            .csv(REPO_LANGUAGES_PATH)
            .select(
                trim(col("repo_name")).alias("repo_name"),
                trim(col("language")).alias("language"),
            )
            .filter(col("language").isNotNull() & (col("language") != ""))
            .dropDuplicates(["repo_name", "language"])
        )

        # Vérifier que chaque dépôt a au plus un langage principal.
        conflicting_languages = (
            repo_languages.groupBy("repo_name")
            .count()
            .filter(col("count") > 1)
            .take(1)
        )
        if conflicting_languages:
            repo_name = conflicting_languages[0]["repo_name"]
            raise ValueError(f"Plusieurs langages dans le CSV pour {repo_name}.")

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
        hourly_with_key = hourly_activity.withColumn(
            "event_hour_key", col("event_hour").cast("string")
        )

        # Conserver tous les dépôts, avec « Inconnu » en l'absence de langage.
        enriched_stats = (
            repo_stats.join(repo_languages, on="repo_name", how="left")
            .withColumn("language", coalesce(col("language"), lit("Inconnu")))
        )
        enriched_stats.createOrReplaceTempView("github_repo_languages")

        language_stats = spark.sql("""
            SELECT
                language,
                COUNT(*) AS repo_count,
                SUM(event_count) AS event_count
            FROM github_repo_languages
            GROUP BY language
        """)

        # Écrire les trois tables Gold.
        write_gold_table(
            repo_stats, REPO_STATS_PATH, "github_repo_stats", "repo_name"
        )
        write_gold_table(
            hourly_with_key,
            HOURLY_ACTIVITY_PATH,
            "github_hourly_activity",
            "event_hour_key",
        )
        write_gold_table(
            language_stats,
            LANGUAGE_STATS_PATH,
            "github_language_stats",
            "language",
        )

        # Relire les tables Gold et afficher les résultats.
        saved_stats = spark.read.format("hudi").load(REPO_STATS_PATH)
        saved_hourly = spark.read.format("hudi").load(HOURLY_ACTIVITY_PATH)
        saved_languages = spark.read.format("hudi").load(LANGUAGE_STATS_PATH)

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

        print("\n========== ACTIVITÉ PAR LANGAGE ==========")
        print(f"Table : {LANGUAGE_STATS_PATH}")
        (
            saved_languages.select("language", "repo_count", "event_count")
            .orderBy(col("event_count").desc(), col("language").asc())
            .show(truncate=False)
        )

        totals = saved_languages.agg(
            spark_sum("repo_count").alias("total_repos"),
            spark_sum("event_count").alias("total_events"),
        ).first()
        print(f"Total des dépôts : {totals['total_repos']}")
        print(f"Total des événements : {totals['total_events']}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()