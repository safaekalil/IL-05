import os
import json
from pathlib import Path
from pyspark.sql import SparkSession

BASE = "s3a://github-lakehouse/"
GOLD = BASE + "gold/"
REPORTS = Path(os.getenv("IL05_REPORTS", "/app/reports")) / "etape3"

def session(name):
    b = SparkSession.builder.appName(name)
    configs = {
        "spark.sql.session.timeZone": "UTC",
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.sql.extensions": "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        "spark.hadoop.fs.s3a.endpoint": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        "spark.hadoop.fs.s3a.access.key": os.environ["AWS_ACCESS_KEY_ID"],
        "spark.hadoop.fs.s3a.secret.key": os.environ["AWS_SECRET_ACCESS_KEY"],
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        "spark.hadoop.fs.s3a.endpoint.region": "us-east-1",
    }
    for k, v in configs.items():
        b = b.config(k, v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s

def report(name, payload):
    REPORTS.mkdir(parents=True, exist_ok=True)
    (REPORTS / name).write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

def require(ok, message):
    if not ok:
        raise RuntimeError(message)

OUTPUT = GOLD + "etape3/"
FEATURES = ["push_count", "pull_request_event_count", "issue_event_count", "distinct_actor_count"]

def save(df, name):
    df.write.mode("overwrite").parquet(OUTPUT + name)

def read(s, name):
    return s.read.parquet(OUTPUT + name)

EXPECTED = 130432
LANG = "github_activity_by_language"
LANG_REPO = LANG + "_and_repository"

def exists(s, suffix):
    path = s._jvm.org.apache.hadoop.fs.Path(GOLD + suffix)
    return path.getFileSystem(s._jsc.hadoopConfiguration()).exists(path)

def gold(s, suffix):
    return s.read.format("hudi").load(GOLD + suffix)

def validate(df, keys, name):
    from pyspark.sql import functions as F
    n = df.count()
    require(n > 0 and df.select(*keys).distinct().count() == n, name + ": clés dupliquées ou table vide")
    require(df.filter(" OR ".join(k+" IS NULL" for k in keys)).count()==0, name+": clé NULL")
    require(df.agg(F.sum("total_events")).first()[0]==EXPECTED,name+": total incorrect")
    return n

def metrics(df):
    from pyspark.sql import functions as F
    aliases = {"push_count":("push_count","push_events"),
               "pull_request_event_count":("pull_request_event_count","pull_request_events","pull_request_count"),
               "issue_event_count":("issue_event_count","issues_events","issues_count"),
               "distinct_actor_count":("distinct_actor_count","distinct_contributors","contributors_count")}
    for target, candidates in aliases.items():
        source=next((c for c in candidates if c in df.columns),None)
        if source and target != source:
            df=df.withColumnRenamed(source,target)
    return df
