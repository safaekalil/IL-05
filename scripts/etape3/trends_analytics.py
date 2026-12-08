"""Classements et variations horaires, heures sans activité incluses."""
from common_stage3 import session, read, save, report, require

def main():
    s=session("IL05-Sara-Trends")
    try:
        for name in ("repo_stats","language_stats","contributor_stats","language_hourly","repo_hourly","hourly_activity"):
            read(s,"github_"+name).createOrReplaceTempView(name)
        bounds=s.sql("SELECT min(hour_start) lo,max(hour_start) hi FROM hourly_activity").first()
        require(bounds.lo is not None,"Activité vide")
        s.sql("""SELECT explode(sequence(timestamp '2015-01-01 00:00:00',
            timestamp '2015-01-01 22:00:00',interval 1 hour)) hour_start""").createOrReplaceTempView("hours")
        queries={
            "top_repositories":"SELECT *, row_number() OVER (ORDER BY total_events DESC,repo_name) activity_rank FROM repo_stats ORDER BY activity_rank LIMIT 10",
            "top_languages":"SELECT *, row_number() OVER (ORDER BY total_events DESC,language) activity_rank FROM language_stats WHERE language <> 'Unknown' ORDER BY activity_rank LIMIT 10",
            "top_contributors":"SELECT *, row_number() OVER (ORDER BY total_events DESC,actor_login) activity_rank FROM contributor_stats ORDER BY activity_rank LIMIT 10",
        }
        for metric in ("push_count","pull_request_event_count","issue_event_count","distinct_actor_count"):
            queries["top_repositories_"+metric]=f"SELECT *,row_number() OVER (ORDER BY {metric} DESC,repo_name) activity_rank FROM repo_stats ORDER BY activity_rank LIMIT 10"
        for key,base in [("language","language_hourly"),("repo_name","repo_hourly")]:
            name="language" if key=="language" else "repo"
            sql=f"""WITH grid AS (
              SELECT d.{key},h.hour_start,coalesce(a.total_events,0) total_events
              FROM (SELECT DISTINCT {key} FROM {base}) d CROSS JOIN hours h
              LEFT JOIN {base} a ON d.{key}=a.{key} AND h.hour_start=a.hour_start
            ), lagged AS (SELECT *,lag(total_events) OVER (PARTITION BY {key} ORDER BY hour_start) previous_events FROM grid)
            SELECT *,total_events-previous_events absolute_change,
            CASE WHEN previous_events>0 THEN round(100.0*(total_events-previous_events)/previous_events,2) END growth_pct
            FROM lagged"""
            df=s.sql(sql)
            save(df,"github_"+name+"_trends")
            read(s,"github_"+name+"_trends").createOrReplaceTempView(name+"_trends")
            condition=" AND language <> 'Unknown'" if name=="language" else ""
            queries["top_growing_"+name]=f"""SELECT *,row_number() OVER (PARTITION BY hour_start ORDER BY absolute_change DESC,{key}) growth_rank
              FROM {name}_trends WHERE absolute_change>0 {condition}"""
        counts={}
        for name,query in queries.items():
            df=s.sql(query)
            if name.startswith("top_growing"):
                df=df.filter("growth_rank <= 10")
            save(df,name)
            counts[name]=df.count()
        report("trends_report.json",{"status":"PASS","period":"2015-01-01 00:00–22:59 UTC","tables":counts,"growth":"variation du nombre d'événements par rapport à l'heure précédente; pourcentage NULL si base nulle"})
        print("PASS: trends")
    finally:
        s.stop()

if __name__=="__main__":
    main()
