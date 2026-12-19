"""BRONZE: keep every source row exactly as it arrived, plus where and when it came from.

All columns stay as text. If we cast here, a bad value would become NULL and the original
would be lost. Reloading a batch replaces only that batch's partition.
"""
import re

from pyspark.sql import Window
from pyspark.sql import functions as F

from .common import exists, list_files, log, path
from .config import SOURCES

QUARANTINE_COLS = ["row_id", "source_system", "record_identifier", "error_reason",
                   "batch_id", "source_file_name", "ingestion_timestamp", "raw_record"]


def match_source(file_name: str):
    return next((n for n, s in SOURCES.items() if re.match(s.pattern, file_name, re.IGNORECASE)), None)


def write_quarantine(df, root, batch_id, source):
    """Replace this batch + source's quarantine rows, so a rerun does not add them twice."""
    (df.select(*QUARANTINE_COLS).write.format("delta").mode("overwrite")
       .partitionBy("batch_id", "source_system")
       .option("replaceWhere", f"batch_id = '{batch_id}' AND source_system = '{source}'")
       .save(path(root, "silver", "quarantine")))


def _read_raw(spark, uri, name):
    if name.lower().endswith(".json"):
        df = spark.read.option("multiLine", True).option("primitivesAsString", True).json(uri)
        nested = [f.name for f in df.schema.fields if f.dataType.typeName() in ("array", "struct")]
        for c in nested:
            df = df.withColumn(c, F.to_json(c))
    else:
        df = spark.read.option("header", True).option("inferSchema", False).csv(uri)
    return df.toDF(*[c.strip().lower() for c in df.columns])


def ingest(spark, root, batch_id, run_ts):
    landed, ingested = {}, {}
    for name, uri, size in list_files(spark, f"{root.rstrip('/')}/landing/{batch_id}"):
        source = match_source(name)
        if source:
            landed.setdefault(source, []).append((name, uri, size))
        elif not name.startswith("_"):
            log("file_ignored", batch_id=batch_id, file=name)
    if not landed:
        raise ValueError(f"No recognised source files in landing/{batch_id}")

    for source, files in landed.items():
        parts = None
        for name, uri, size in files:
            df = _read_raw(spark, uri, name) if size else None
            missing = sorted(set(SOURCES[source].required) - set(df.columns if df else []))
            if missing:   # a malformed file is set aside; the other files still load
                reason = "FILE_REJECTED: missing columns " + ", ".join(missing)
                log("file_rejected", batch_id=batch_id, file=name, reason=reason)
                bad = spark.createDataFrame(
                    [(f"file:{batch_id}:{name}", source, name, reason, batch_id, name, run_ts,
                      None)], "row_id string, source_system string, record_identifier string, "
                    "error_reason string, batch_id string, source_file_name string, "
                    "ingestion_timestamp timestamp, raw_record string")
                write_quarantine(bad, root, batch_id, source)
                continue
            business = df.columns
            df = (df.withColumn("_raw_record", F.to_json(F.struct(*business)))
                    .withColumn("_source_file_name", F.lit(name)))
            parts = df if parts is None else parts.unionByName(df, allowMissingColumns=True)
        if parts is None:
            continue
        # A stable id per physical row, even when two rows are exact copies.
        copy_no = F.row_number().over(Window.partitionBy("_raw_record").orderBy("_source_file_name"))
        op = F.col("operation") if "operation" in parts.columns else F.lit("INSERT")
        out = (parts.withColumn("_row_id", F.sha2(F.concat_ws("|", F.lit(source), F.lit(batch_id),
                                                              "_raw_record", copy_no), 256))
                    .withColumn("_source_system", F.lit(source))
                    .withColumn("_batch_id", F.lit(batch_id))
                    .withColumn("_operation_type", op)
                    .withColumn("_ingestion_timestamp", F.lit(run_ts)))
        target = path(root, "bronze", source)
        w = (out.write.format("delta").mode("overwrite").partitionBy("_batch_id")
                .option("mergeSchema", "true"))    # new source columns are added, not refused
        if exists(spark, target):
            w = w.option("replaceWhere", f"_batch_id = '{batch_id}'")
        w.save(target)
        ingested[source] = out.count()
        log("bronze_loaded", batch_id=batch_id, source=source, rows=ingested[source])
    return ingested
