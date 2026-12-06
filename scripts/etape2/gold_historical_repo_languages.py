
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
    sum as spark_sum,
    count,
    countDistinct,
    current_timestamp,
    sha2,
    desc,
    to_json,
    struct
)
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number


# ============================================================
# 1. CONFIGURATION
# ============================================================

SILVER_PATH = (
    "s3a://github-lakehouse/silver/github_events_hudi/"
)

HISTORICAL_PATH = (
    "s3a://github-lakehouse/silver/repository_languages_historical/"
)

GOLD_PATH = (
    "s3a://github-lakehouse/gold/github_activity_by_language/"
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
        .appName("IL05-Silver-To-Gold-Languages")

        # ----------------------------------------------------
        # Serializer obligatoire pour Apache Hudi
        # ----------------------------------------------------

        .config(
            "spark.serializer",
            "org.apache.spark.serializer.KryoSerializer"
        )

        # ----------------------------------------------------
        # Configuration Hudi
        # ----------------------------------------------------

        .config("spark.jars", HUDI_JAR)

        .config(
            "spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"
        )

        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog"
        )

        # ----------------------------------------------------
        # Configuration MinIO / S3A
        # ----------------------------------------------------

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

    print("\nConfiguration Spark :")
    print(
        "Serializer :",
        spark.sparkContext.getConf().get("spark.serializer")
    )

    return spark


# ============================================================
# 3. LECTURE DES DONNEES SILVER
# ============================================================

def read_silver(spark):

    print("\n[1] Lecture des événements Silver Hudi...")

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
        "event_date",
        "repo_language_observed"
    ]

    missing = [
        name
        for name in required_columns
        if name not in silver.columns
    ]

    if missing:
        raise ValueError(
            f"Colonnes manquantes dans Silver : {missing}"
        )

    total = silver.count()

    print("\nNombre d'événements Silver :", total)

    print("\nSchéma Silver :")
    silver.printSchema()

    if total == 0:
        raise ValueError("La table Silver est vide.")

    return silver, total


# ============================================================
# 4. LECTURE DU REFERENTIEL HISTORIQUE
# ============================================================

def read_historical_languages(spark):

    print("\n[2] Lecture du référentiel historique...")

    historical = (
        spark.read
        .parquet(HISTORICAL_PATH)
    )

    required_columns = [
        "repo_name",
        "primary_language",
        "evidence_count"
    ]

    missing = [
        name
        for name in required_columns
        if name not in historical.columns
    ]

    if missing:
        raise ValueError(
            f"Colonnes manquantes dans le référentiel : {missing}"
        )

    historical = historical.select(
        "repo_name",
        "primary_language",
        "evidence_count"
    )

    # --------------------------------------------------------
    # Normalisation du nom du dépôt
    # --------------------------------------------------------

    historical = (
        historical
        .withColumn(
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
        .filter(
            col("repo_key").isNotNull()
            & (col("repo_key") != "")
            & col("primary_language").isNotNull()
            & (trim(col("primary_language")) != "")
        )
    )

    # --------------------------------------------------------
    # Agrégation des preuves par dépôt et langage
    # --------------------------------------------------------

    historical = (
        historical
        .groupBy(
            "repo_key",
            "primary_language"
        )
        .agg(
            spark_sum("evidence_count").alias(
                "evidence_count"
            )
        )
    )

    # --------------------------------------------------------
    # Conservation du langage ayant le plus de preuves
    # pour chaque clé de dépôt
    # --------------------------------------------------------

    window = (
        Window
        .partitionBy("repo_key")
        .orderBy(
            desc("evidence_count"),
            col("primary_language").asc()
        )
    )

    historical = (
        historical
        .withColumn(
            "rank",
            row_number().over(window)
        )
        .filter(col("rank") == 1)
        .select(
            "repo_key",
            col("primary_language").alias(
                "historical_language"
            )
        )
    )

    total_historical = historical.count()

    print(
        "Nombre de dépôts dans le référentiel :",
        total_historical
    )

    duplicate_keys = (
        total_historical
        - historical.select("repo_key").distinct().count()
    )

    if duplicate_keys != 0:
        raise ValueError(
            "Le référentiel contient des clés de dépôts dupliquées."
        )

    print("Clés de dépôt historiques uniques : OK")

    return historical


# ============================================================
# 5. ENRICHISSEMENT DES EVENEMENTS SILVER
# ============================================================

def enrich_silver(silver, historical):

    print("\n[3] Enrichissement des événements Silver...")

    # --------------------------------------------------------
    # Création de la clé de jointure
    # --------------------------------------------------------

    events = (
        silver
        .withColumn(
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
    )

    silver_before_join = events.count()

    # --------------------------------------------------------
    # Jointure gauche avec le référentiel historique
    # --------------------------------------------------------

    events = events.join(
        historical,
        on="repo_key",
        how="left"
    )

    silver_after_join = events.count()

    # --------------------------------------------------------
    # Contrôle : la jointure ne doit pas multiplier les lignes
    # --------------------------------------------------------

    if silver_before_join != silver_after_join:
        raise ValueError(
            "ERREUR : la jointure historique a modifié "
            "le nombre d'événements Silver."
        )

    print(
        "Événements avant jointure :",
        silver_before_join
    )

    print(
        "Événements après jointure :",
        silver_after_join
    )

    # --------------------------------------------------------
    # Priorité des sources de langage :
    # 1. repo_language_observed dans Silver
    # 2. primary_language historique
    # 3. Unknown
    # --------------------------------------------------------

    silver_language = when(
        col("repo_language_observed").isNotNull()
        & (trim(col("repo_language_observed")) != ""),
        trim(col("repo_language_observed"))
    )

    events = events.withColumn(
        "language",
        coalesce(
            silver_language,
            col("historical_language"),
            lit("Unknown")
        )
    )

    # --------------------------------------------------------
    # Traçabilité de la source du langage
    # --------------------------------------------------------

    events = events.withColumn(
        "language_source",
        when(
            silver_language.isNotNull(),
            lit("silver")
        )
        .when(
            col("historical_language").isNotNull(),
            lit("historical")
        )
        .otherwise(
            lit("unknown")
        )
    )

    # --------------------------------------------------------
    # Résultats de l'enrichissement
    # --------------------------------------------------------

    print("\nRépartition des sources de langage :")

    (
        events
        .groupBy("language_source")
        .count()
        .orderBy(desc("count"))
        .show()
    )

    print("\nRépartition des langages enrichis :")

    (
        events
        .groupBy("language")
        .count()
        .orderBy(desc("count"))
        .show(30, truncate=False)
    )

    return events


# ============================================================
# 6. CREATION DE LA TABLE GOLD PAR LANGAGE
# ============================================================

def create_gold_languages(events, by_repo=False):
    keys = ["language", "repo_name"] if by_repo else ["language"]

    print("\n[4] Calcul des indicateurs Gold par langage...")

    gold = (
        events
        .groupBy(*keys)
        .agg(

            # Nombre total d'événements
            count("*").alias("total_events"),

            # Nombre de dépôts distincts
            countDistinct("repo_name").alias(
                "distinct_repositories"
            ),

            # Nombre de contributeurs distincts
            countDistinct("actor_login").alias(
                "distinct_contributors"
            ),

            # Nombre de PushEvent
            spark_sum(
                when(
                    col("event_type") == "PushEvent",
                    1
                ).otherwise(0)
            ).alias("push_events"),

            # Nombre de PullRequestEvent
            spark_sum(
                when(
                    col("event_type") == "PullRequestEvent",
                    1
                ).otherwise(0)
            ).alias("pull_request_events"),

            # Nombre de IssuesEvent
            spark_sum(
                when(
                    col("event_type") == "IssuesEvent",
                    1
                ).otherwise(0)
            ).alias("issues_events"),

            # Nombre de jours actifs
            countDistinct("event_date").alias(
                "active_days"
            )
        )
    )

    # --------------------------------------------------------
    # Identifiant unique et date de traitement
    # --------------------------------------------------------

    gold = (
        gold
        .withColumn(
            "gold_id",
            sha2(to_json(struct(*keys)), 256) if by_repo else sha2(col("language"), 256)
        )
        .withColumn(
            "processing_ts",
            current_timestamp()
        )
        .select(
            "gold_id",
            *keys,
            "total_events",
            "distinct_repositories",
            "distinct_contributors",
            "push_events",
            "pull_request_events",
            "issues_events",
            "active_days",
            "processing_ts"
        )
    )

    return gold


# ============================================================
# 7. VALIDATION GOLD
# ============================================================

def validate_gold(gold, silver_count):

    print("\n[5] Validation de la table Gold...")

    gold_count = gold.count()

    total_gold_events = (
        gold
        .agg(
            spark_sum("total_events").alias(
                "total_events"
            )
        )
        .first()["total_events"]
    )

    duplicate_ids = (
        gold_count
        - gold.select("gold_id").distinct().count()
    )

    null_languages = (
        gold
        .filter(
            col("language").isNull()
            | (trim(col("language")) == "")
        )
        .count()
    )

    null_ids = (
        gold
        .filter(col("gold_id").isNull())
        .count()
    )

    print("\n========== VALIDATION GOLD ==========")

    print("Nombre de langages :", gold_count)
    print("Événements Silver   :", silver_count)
    print("Événements Gold     :", total_gold_events)
    print("IDs Gold dupliqués  :", duplicate_ids)
    print("IDs Gold NULL       :", null_ids)
    print("Langages NULL       :", null_languages)

    # --------------------------------------------------------
    # Vérification de la conservation des événements
    # --------------------------------------------------------

    if total_gold_events != silver_count:
        raise ValueError(
            "ERREUR : le total des événements Gold "
            "ne correspond pas au total Silver."
        )

    # --------------------------------------------------------
    # Vérification des identifiants
    # --------------------------------------------------------

    if duplicate_ids != 0:
        raise ValueError(
            "ERREUR : des identifiants Gold sont dupliqués."
        )

    if null_ids != 0:
        raise ValueError(
            "ERREUR : des identifiants Gold sont NULL."
        )

    # --------------------------------------------------------
    # Vérification des langages
    # --------------------------------------------------------

    if null_languages != 0:
        raise ValueError(
            "ERREUR : certains langages sont NULL."
        )

    print("\nVALIDATION GOLD : REUSSIE")


# ============================================================
# 8. ECRITURE DANS MINIO / HUDI
# ============================================================

def write_gold(gold, path=GOLD_PATH, table="github_activity_by_language"):

    print("\n[6] Écriture de la table Gold dans MinIO...")

    (
        gold.write
        .format("hudi")
        .options(
            **{
                "hoodie.table.name":
                    table,

                "hoodie.datasource.write.table.type":
                    "COPY_ON_WRITE",

                "hoodie.datasource.write.operation":
                    "upsert",

                "hoodie.datasource.write.recordkey.field":
                    "gold_id",

                "hoodie.datasource.write.precombine.field":
                    "processing_ts",

                "hoodie.datasource.write.keygenerator.class":
                    "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
            }
        )
        .mode("overwrite")
        .save(path)
    )

    print("\nÉcriture Gold terminée.")

    print("Destination :", path)


# ============================================================
# 9. VERIFICATION APRES ECRITURE
# ============================================================

def verify_gold(spark, silver_count):

    print("\n[7] Vérification de la table Gold enregistrée...")

    result = (
        spark.read
        .format("hudi")
        .load(GOLD_PATH)
    )

    result_count = result.count()

    result_events = (
        result
        .agg(
            spark_sum("total_events").alias(
                "total_events"
            )
        )
        .first()["total_events"]
    )

    print("\n========== VERIFICATION APRES ECRITURE ==========")

    print("Nombre de lignes Gold :", result_count)
    print("Nombre d'événements Gold :", result_events)
    print("Nombre d'événements Silver :", silver_count)

    if result_events != silver_count:
        raise ValueError(
            "ERREUR : la vérification après écriture a échoué."
        )

    if result_count == 0:
        raise ValueError(
            "ERREUR : la table Gold est vide."
        )

    print("\nLecture Gold Hudi : OK")

    print("\nTop 20 des langages :")

    (
        result
        .orderBy(desc("total_events"))
        .show(20, truncate=False)
    )

    print("\nSchéma Gold :")
    result.printSchema()


# ============================================================
# 10. PROGRAMME PRINCIPAL
# ============================================================

def main():

    print("\n")
    print("=" * 60)
    print("       SILVER -> GOLD : ACTIVITE PAR LANGAGE")
    print("=" * 60)

    spark = create_spark_session()

    spark.sparkContext.setLogLevel("WARN")

    try:

        # ----------------------------------------------------
        # Etape 1 : lecture Silver
        # ----------------------------------------------------

        silver, silver_count = read_silver(spark)

        # ----------------------------------------------------
        # Etape 2 : lecture référentiel historique
        # ----------------------------------------------------

        historical = read_historical_languages(spark)

        # ----------------------------------------------------
        # Etape 3 : enrichissement des événements Silver
        # ----------------------------------------------------

        events = enrich_silver(
            silver,
            historical
        )

        # ----------------------------------------------------
        # Etape 4 : agrégation Gold
        # ----------------------------------------------------

        gold = create_gold_languages(events)

        # ----------------------------------------------------
        # Etape 5 : validation Gold
        # ----------------------------------------------------

        validate_gold(
            gold,
            silver_count
        )

        # ----------------------------------------------------
        # Etape 6 : écriture Hudi dans MinIO
        # ----------------------------------------------------

        write_gold(gold)
        by_repo = create_gold_languages(events, by_repo=True)
        validate_gold(by_repo, silver_count)
        repo_path = GOLD_PATH.rstrip("/") + "_and_repository/"
        write_gold(by_repo, repo_path, "github_activity_by_language_and_repository")
        validate_gold(spark.read.format("hudi").load(repo_path), silver_count)

        # ----------------------------------------------------
        # Etape 7 : lecture et vérification Hudi
        # ----------------------------------------------------

        verify_gold(
            spark,
            silver_count
        )

        print("\n")
        print("=" * 60)
        print("       SUCCES : SILVER -> GOLD TERMINE")
        print("=" * 60)

        print("\nTable Gold créée :")
        print(GOLD_PATH)

    except Exception as error:

        print("\nERREUR DURANT LE TRAITEMENT GOLD :")
        print(str(error))

        raise

    finally:

        spark.stop()


# ============================================================
# POINT D'ENTREE
# ============================================================

if __name__ == "__main__":
    main()
