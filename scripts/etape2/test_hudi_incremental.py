"""Non-destructive incremental Hudi test in a dedicated unique test table."""
from uuid import uuid4
from pyspark.sql import SparkSession
from extract_historical_repo_languages import create_spark

if __name__ == "__main__":
    spark = create_spark("IL05-Hudi-Incremental")
    path = "s3a://github-lakehouse/tests/hudi_incremental/" + uuid4().hex
    options = {
        "hoodie.table.name": "il05_incremental_test",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.recordkey.field": "event_id",
        "hoodie.datasource.write.precombine.field": "version",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.insert.shuffle.parallelism": "2",
    }
    def write(rows, mode):
        (spark.createDataFrame(rows, "event_id string, version long")
         .write.format("hudi").options(**options).mode(mode).save(path))
    try:
        write([("first", 1)], "errorifexists")
        # Hudi 1.0 timeline filenames contain requested and completion instants.
        timeline = spark._jvm.org.apache.hadoop.fs.Path(path + "/.hoodie/timeline")
        fs = timeline.getFileSystem(spark._jsc.hadoopConfiguration())
        commits = [f.getPath().getName() for f in fs.listStatus(timeline)
                   if f.getPath().getName().endswith(".commit")]
        if len(commits) != 1 or "_" not in commits[0]:
            raise RuntimeError("Expected Hudi 1.0 completed commit filename.")
        checkpoint = commits[0].split("_", 1)[1].split(".", 1)[0]
        write([("second", 2)], "append")
        incremental = (spark.read.format("hudi")
            .option("hoodie.datasource.query.type", "incremental")
            .option("hoodie.datasource.read.begin.instanttime", checkpoint)
            .load(path))
        actual = {tuple(r) for r in incremental.select("event_id", "version").collect()}
        assert ("second", 2) in actual, actual
        assert actual <= {("first", 1), ("second", 2)}, actual
        # Boundary may be inclusive; ensure the newly arriving row is present.
        assert spark.read.format("hudi").load(path).count() == 2
        print(f"PASS incremental: new event visible after checkpoint {checkpoint}; {actual}")
    finally:
        spark.stop()
