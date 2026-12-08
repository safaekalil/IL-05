from common_stage3 import BASE, FEATURES, session, read, require, report
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

def main():
    s=session("IL05-Sara-Tests")
    try:
        n=s.read.format("hudi").load(BASE+"gold/github_activity_by_language/").agg(F.sum("total_events")).first()[0]
        require(n==130432,"Gold incomplet")
        tables={}
        for name,keys in {
            "github_repo_stats":["repo_name"],"github_language_stats":["language"],
            "github_hourly_activity":["hour_start"],"github_language_repo_stats":["language","repo_name"],
            "github_contributor_stats":["actor_login"],"github_language_hourly":["language","hour_start"],
            "github_repo_hourly":["repo_name","hour_start"],"github_language_trends":["language","hour_start"],
            "github_repo_trends":["repo_name","hour_start"]}.items():
            df=read(s,name)
            count=df.count()
            require(df.select(*keys).distinct().count()==count,name+": doublons")
            require(df.agg(F.sum("total_events")).first()[0]==n,name+": total incorrect")
            tables[name]=count
            if name.endswith("_trends"):
                require(df.groupBy(keys[0]).count().filter("count <> 23").count()==0,name+": heures manquantes")
                require(df.filter("previous_events IS NOT NULL AND absolute_change <> total_events-previous_events").count()==0,name+": variation incorrecte")
        gold=s.read.format("hudi").load(BASE+"gold/github_activity_by_language/")
        ours=read(s,"github_language_stats").select("language","total_events")
        # Le Gold de l'étape 2 est vérifié indépendamment.
        expected=gold.select("language","total_events")
        require(ours.exceptAll(expected).count()==0 and expected.exceptAll(ours).count()==0,"Gold langage différent de l'étape 2")
        for dim, name in [("language","github_language"),("repo_name","github_repo")]:
            hourly=read(s,name+"_hourly").groupBy(dim).agg(F.sum("total_events").alias("total_events"))
            base=read(s,name+"_stats").select(dim,"total_events")
            require(hourly.exceptAll(base).count()==0 and base.exceptAll(hourly).count()==0,name+": statistiques horaires incohérentes")
        for name,key,metric in [
            ("top_repositories","repo_name","total_events"),("top_languages","language","total_events"),
            ("top_contributors","actor_login","total_events")]+[
            ("top_repositories_"+c,"repo_name",c) for c in FEATURES]:
            df=read(s,name)
            base=read(s,{"repo_name":"github_repo_stats","language":"github_language_stats","actor_login":"github_contributor_stats"}[key])
            if key=="language": base=base.filter("language <> 'Unknown'")
            expected=base.orderBy(F.desc(metric),F.asc(key)).limit(10).select(key,metric)
            require(df.select(key,metric).exceptAll(expected).count()==0 and expected.exceptAll(df.select(key,metric)).count()==0,name+": classement incorrect")
        repos=read(s,"github_repo_stats")
        clusters=read(s,"github_repo_clusters")
        model=PipelineModel.load(BASE+"models/etape3/kmeans_repositories")
        k=model.stages[-1].getK()
        require(clusters.count()==repos.count()==clusters.select("repo_name").distinct().count(),"Couverture clustering")
        pred=model.transform(repos).select("repo_name","cluster_id")
        require(pred.exceptAll(clusters.select("repo_name","cluster_id")).count()==0,"Prédictions incohérentes")
        require(clusters.filter(F.col("cluster_id").isNull() | (F.col("cluster_id")<0) | (F.col("cluster_id")>=k)).count()==0,"cluster invalide")
        require(clusters.select("cluster_id").distinct().count()==k,"Cluster vide")
        profiles=read(s,"github_cluster_profiles")
        require(profiles.agg(F.sum("repo_count")).first()[0]==repos.count(),"Profils incomplets")
        report("validation_etape3.json",{"status":"PASS","gold_events":n,"tables":tables,"repositories":repos.count(),"k":k})
        print("PASS: ETAPE 3 VALIDEE")
    finally:
        s.stop()

if __name__=="__main__":
    main()
