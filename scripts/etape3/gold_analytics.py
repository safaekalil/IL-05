"""Gold-first : ne modifie aucune table de l'étape 2."""
from common_stage3 import *
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def main():
    s=session("IL05-Gold-first")
    try:
        sources={}
        l=metrics(gold(s,LANG))
        lr=metrics(gold(s,LANG_REPO))
        validate(l,["language"],LANG)
        validate(lr,["language","repo_name"],LANG_REPO)
        cols=["total_events",*FEATURES[:3]]
        require(all(c in l.columns and c in lr.columns for c in cols),"Compteurs Gold absents")
        l.createOrReplaceTempView("gold_language")
        lr.createOrReplaceTempView("gold_language_repo")
        def emit(df,name,source,keys):
            validate(df,keys,name)
            save(df,name)
            sources[name]=source
        emit(s.sql("SELECT *,100.0*total_events/130432 activity_pct FROM gold_language").drop(*[c for c in l.columns if c.startswith("_hoodie_")]),"github_language_stats",LANG,["language"])
        emit(lr.select("language","repo_name",*cols,*[c for c in ["distinct_actor_count"] if c in lr.columns]),"github_language_repo_stats",LANG_REPO,["language","repo_name"])
        silver=None
        def events():
            nonlocal silver
            if silver is None:
                silver=s.read.format("hudi").load(BASE+"silver/github_events_hudi/").select("event_id","repo_name","actor_login","event_type","event_ts","repo_language_observed").cache()
                require(silver.count()==EXPECTED and silver.select("event_id").distinct().count()==EXPECTED,"Silver invalide")
            return silver
        # Les compteurs d'événements sont additifs, pas les contributeurs distincts.
        repos=s.sql("SELECT repo_name,"+",".join("sum("+c+") "+c for c in cols)+" FROM gold_language_repo GROUP BY repo_name")
        repo_path="github_activity_by_repository"
        if exists(s,repo_path):
            r=metrics(gold(s,repo_path))
            validate(r,["repo_name"],repo_path)
            require(r.select("repo_name",*cols).exceptAll(repos).count()==0 and repos.exceptAll(r.select("repo_name",*cols)).count()==0,"Gold dépôt incohérent")
            repos=r.select("repo_name",*cols,"distinct_actor_count")
            source=repo_path
        else:
            one=lr.groupBy("repo_name").count()
            if "distinct_actor_count" in lr.columns and one.filter("count > 1").count()==0:
                repos=repos.join(lr.select("repo_name","distinct_actor_count"),"repo_name")
                source=LANG_REPO
            else:
                repos=repos.join(events().groupBy("repo_name").agg(F.countDistinct("actor_login").alias("distinct_actor_count")),"repo_name")
                source=LANG_REPO+" + Silver (distinct actors uniquement)"
        emit(repos,"github_repo_stats",source,["repo_name"])
        # Les tables horaires sont optionnelles dans le pipeline historique.
        repo_hour=os.getenv("IL05_GOLD_REPO_HOUR","github_activity_by_repository_hour")
        if exists(s,repo_hour):
            h=metrics(gold(s,repo_hour))
            if "hour_start" not in h.columns:
                h=h.withColumn("hour_start",F.expr("make_timestamp(year(event_date),month(event_date),day(event_date),event_hour,0,0)"))
            h=h.withColumn("hour_start",F.col("hour_start").cast("timestamp"))
            source=repo_hour
        else:
            e=events().withColumn("hour_start",F.date_trunc("hour","event_ts"))
            h=e.groupBy("repo_name","hour_start").agg(F.count("*").alias("total_events"),*[F.sum(F.when(F.col("event_type")==t,1).otherwise(0)).alias(c) for t,c in zip(["PushEvent","PullRequestEvent","IssuesEvent"],FEATURES[:3])])
            source="Silver (Gold dépôt/heure absent)"
        emit(h.select("repo_name","hour_start",*cols),"github_repo_hourly",source,["repo_name","hour_start"])
        emit(h.groupBy("hour_start").agg(*[F.sum(c).alias(c) for c in cols]),"github_hourly_activity",source,["hour_start"])
        lang_hour="github_activity_by_language_hour"
        if exists(s,lang_hour):
            h=gold(s,lang_hour)
            if "hour_start" not in h.columns:
                h=h.withColumn("hour_start",F.expr("make_timestamp(year(event_date),month(event_date),day(event_date),event_hour,0,0)"))
            h=h.withColumn("hour_start",F.col("hour_start").cast("timestamp"))
            source=lang_hour
        else:
            ref=s.read.parquet(BASE+"silver/repository_languages_historical/").select(F.lower(F.trim("repo_name")).alias("repo_key"),F.trim("primary_language").alias("historical_language"),"evidence_count")
            ref=ref.filter("repo_key IS NOT NULL AND repo_key <> '' AND historical_language IS NOT NULL AND historical_language <> ''").groupBy("repo_key","historical_language").agg(F.sum("evidence_count").alias("evidence_count"))
            ref=ref.withColumn("rn",F.row_number().over(Window.partitionBy("repo_key").orderBy(F.desc("evidence_count"),F.asc("historical_language")))).filter("rn=1").select("repo_key","historical_language")
            e=events().withColumn("repo_key",F.lower(F.trim(F.regexp_extract("repo_name",r"^([^/]+/[^/]+)$",1)))).join(ref,"repo_key","left")
            e=e.withColumn("language",F.coalesce(F.when(F.length(F.trim("repo_language_observed"))>0,F.trim("repo_language_observed")),F.col("historical_language"),F.lit("Unknown")))
            h=e.groupBy("language",F.date_trunc("hour","event_ts").alias("hour_start")).count().withColumnRenamed("count","total_events")
            source="Silver + référentiel historique (Gold langage/heure absent)"
        emit(h.select("language","hour_start","total_events"),"github_language_hourly",source,["language","hour_start"])
        cpath="github_activity_by_contributor"
        if exists(s,cpath):
            c=gold(s,cpath).select("actor_login","total_events","distinct_repositories")
            source=cpath
        else:
            c=events().groupBy("actor_login").agg(F.count("*").alias("total_events"),F.countDistinct("repo_name").alias("distinct_repositories"))
            source="Silver (Gold contributeur absent)"
        emit(c,"github_contributor_stats",source,["actor_login"])
        report("analytics_report.json",{"status":"PASS","sources":sources,"events":EXPECTED})
        print("PASS: Gold analytics",sources)
    finally:
        s.stop()
if __name__=="__main__": main()
