"""Spark session, storage paths, logging and small helpers shared by every stage."""
import json
import sys
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.3.0"


def get_spark(local: bool = False) -> SparkSession:
    b = (SparkSession.builder.appName("abc-motors")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog",
                 "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4"))   # small data: avoid 200 tiny files
    if local:
        b = (b.master("local[4]").config("spark.jars.packages", DELTA_PACKAGE)
             .config("spark.driver.memory", "1g").config("spark.sql.shuffle.partitions", "1")
             .config("spark.default.parallelism", "1").config("spark.sql.codegen.wholeStage", "false").config("spark.ui.enabled", "false")
             .config("spark.databricks.delta.snapshotPartitions", "2")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.driver.host", "127.0.0.1"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def log(event: str, **fields):
    """One JSON object per line, so CloudWatch Logs Insights can query the fields."""
    print(json.dumps({"ts": datetime.now(timezone.utc).isoformat(), "event": event, **fields},
                     default=str), flush=True, file=sys.stdout)


def path(root: str, layer: str, table: str) -> str:
    return f"{root.rstrip('/')}/{layer}/{table}"


def _fs(spark, p):
    jpath = spark._jvm.org.apache.hadoop.fs.Path(p)
    return jpath.getFileSystem(spark._jsc.hadoopConfiguration()), jpath


def exists(spark, p: str) -> bool:
    """True if a Delta table already exists at this path."""
    fs, jpath = _fs(spark, p + "/_delta_log")
    return fs.exists(jpath)


def list_files(spark, folder: str):
    fs, jpath = _fs(spark, folder)
    if not fs.exists(jpath):
        raise FileNotFoundError(f"Landing folder not found: {folder}")
    return sorted((s.getPath().getName(), s.getPath().toString(), s.getLen())
                  for s in fs.listStatus(jpath) if s.isFile())


def read(spark, p: str) -> DataFrame:
    return spark.read.format("delta").load(p)


def create_if_missing(spark, p: str, ddl: str, partition_by=()):
    if not exists(spark, p):
        w = spark.createDataFrame([], ddl).write.format("delta")
        (w.partitionBy(*partition_by) if partition_by else w).save(p)


def append(df: DataFrame, p: str):
    df.write.format("delta").mode("append").option("mergeSchema", "true").save(p)


def row_hash(cols):
    """Fingerprint of a row. Same content gives the same hash, so a replay changes nothing."""
    return F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("~"))
                                     for c in cols]), 256)


def count_by(df: DataFrame, col: str) -> dict:
    return {r[0]: r[1] for r in df.groupBy(col).count().collect()}
