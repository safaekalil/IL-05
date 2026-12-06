from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, round


REPO_STATS_PATH = "/app/data/gold/github_repo_stats_hudi"
CLUSTERS_PATH = "/app/data/gold/github_repo_clusters_hudi"

FEATURE_COLUMNS = [
    "push_count",
    "pull_request_event_count",
    "issue_event_count",
    "distinct_actor_count",
]


def main():
    spark = (
        SparkSession.builder
        .appName("GitHub Repository Clustering")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Lire une ligne de statistiques par dépôt.
        repos = spark.read.format("hudi").load(REPO_STATS_PATH)
        repos = repos.select("repo_name", *FEATURE_COLUMNS)

        # Assembler les quatre compteurs et les mettre à la même échelle.
        assembler = VectorAssembler(
            inputCols=FEATURE_COLUMNS, outputCol="raw_features"
        )
        vectors = assembler.transform(repos)

        scaler = StandardScaler(
            inputCol="raw_features", outputCol="features", withStd=True
        )
        features = scaler.fit(vectors).transform(vectors).cache()

        evaluator = ClusteringEvaluator(
            featuresCol="features",
            predictionCol="cluster_id",
            metricName="silhouette",
            distanceMeasure="squaredEuclidean",
        )

        print("\n========== COMPARAISON DES MODÈLES ==========")
        best_model = None
        best_score = float("-inf")

        for k in (2, 3, 4):
            model = KMeans(
                k=k, seed=42, featuresCol="features", predictionCol="cluster_id"
            ).fit(features)
            score = evaluator.evaluate(model.transform(features))
            print(f"k = {k} | silhouette = {score:.4f}")

            if score > best_score:
                best_model = model
                best_score = score

        print(f"\nModèle retenu : k = {best_model.getK()}")
        predictions = best_model.transform(features).select(
            "repo_name", "cluster_id", *FEATURE_COLUMNS
        )

        # Enregistrer le cluster de chaque dépôt dans Gold.
        (
            predictions.write.format("hudi")
            .option("hoodie.table.name", "github_repo_clusters")
            .option("hoodie.datasource.write.recordkey.field", "repo_name")
            .option(
                "hoodie.datasource.write.keygenerator.class",
                "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
            )
            .option("hoodie.datasource.write.operation", "bulk_insert")
            .mode("overwrite")
            .save(CLUSTERS_PATH)
        )

        # Relire Gold et résumer chaque groupe dans les unités d'origine.
        clusters = spark.read.format("hudi").load(CLUSTERS_PATH)
        print(f"Dépôts enregistrés : {clusters.count()}")
        print("\n========== PROFILS DES CLUSTERS ==========")
        (
            clusters.groupBy("cluster_id")
            .agg(
                count("*").alias("repo_count"),
                round(avg("push_count"), 2).alias("avg_push_count"),
                round(avg("pull_request_event_count"), 2).alias("avg_pr_events"),
                round(avg("issue_event_count"), 2).alias("avg_issue_events"),
                round(avg("distinct_actor_count"), 2).alias("avg_distinct_actors"),
            )
            .orderBy("cluster_id")
            .show(truncate=False)
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()