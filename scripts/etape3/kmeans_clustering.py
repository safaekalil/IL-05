"""Méthode de Sara : quatre variables, StandardScaler, KMeans 2 à 4."""
from common_stage3 import BASE, OUTPUT, FEATURES, session, read, save, report, require
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F
import math

def main():
    s=session("IL05-Sara-KMeans")
    try:
        repos=read(s,"github_repo_stats").select("repo_name",*FEATURES).cache()
        n=repos.count()
        require(n>=3,"Pas assez de dépôts")
        pre=Pipeline(stages=[VectorAssembler(inputCols=FEATURES,outputCol="raw_features"),StandardScaler(inputCol="raw_features",outputCol="features",withStd=True)]).fit(repos)
        data=pre.transform(repos).cache()
        evaluator=ClusteringEvaluator(featuresCol="features",predictionCol="cluster_id",metricName="silhouette",distanceMeasure="squaredEuclidean")
        best=None
        scores=[]
        for k in range(2, min(6, data.select("features").distinct().count()-1)+1):
            model=KMeans(k=k,seed=42,featuresCol="features",predictionCol="cluster_id").fit(data)
            pred=model.transform(data)
            if pred.select("cluster_id").distinct().count()!=k:
                continue
            score=evaluator.evaluate(pred)
            if not math.isfinite(score):
                continue
            scores.append({"k":k,"silhouette":score})
            if best is None or score>best[0]:
                best=(score,k,model)
        require(best is not None,"Aucun clustering valide")
        score,k,model=best
        pipeline=PipelineModel(stages=pre.stages+[model])
        pipeline.write().overwrite().save(BASE+"models/etape3/kmeans_repositories")
        output=pipeline.transform(repos).select("repo_name","cluster_id",*FEATURES)
        save(output,"github_repo_clusters")
        summary=output.groupBy("cluster_id").agg(F.count("*").alias("repo_count"),*[F.avg(c).alias("avg_"+c) for c in FEATURES])
        save(summary,"github_cluster_profiles")
        report("kmeans_report.json",{"status":"PASS","repositories":n,"features":FEATURES,"scores":scores,"best_k":k,"silhouette":score,"profiles":[r.asDict() for r in summary.orderBy("cluster_id").collect()]})
        print("PASS: KMeans",k,score)
    finally:
        s.stop()

if __name__=="__main__":
    main()
