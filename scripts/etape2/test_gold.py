"""Validate the saved Gold table(s) against Silver, without rewriting data."""
from pyspark.sql import functions as F
from gold_historical_repo_languages import create_spark_session, SILVER_PATH, GOLD_PATH

if __name__ == "__main__":
    spark = create_spark_session()
    try:
        silver = spark.read.format("hudi").load(SILVER_PATH)
        expected = {r.event_type: r["count"] for r in silver.groupBy("event_type").count().collect()}
        for path in (GOLD_PATH, GOLD_PATH.rstrip("/") + "_and_repository/"):
            gold = spark.read.format("hudi").load(path)
            n = gold.count()
            assert n > 0 and gold.select("gold_id").distinct().count() == n
            assert gold.filter(F.col("gold_id").isNull() | F.col("language").isNull() |
                               (F.trim("language") == "")).count() == 0
            totals = gold.agg(*[F.sum(c).alias(c) for c in
                ("total_events", "push_events", "pull_request_events", "issues_events")]).first()
            assert totals.total_events == sum(expected.values())
            for field, event in (("push_events","PushEvent"),("pull_request_events","PullRequestEvent"),("issues_events","IssuesEvent")):
                assert totals[field] == expected.get(event, 0), (path, field, totals[field])
            print(f"PASS: {path}, {n} rows, {totals.total_events} events")
    finally:
        spark.stop()
