"""RECONCILIATION: prove that Gold matches the source files. A mismatch fails the run.

The expected answer is rebuilt straight from Bronze (the raw text), not from Silver. That way
a bug in the Silver MERGE cannot hide itself.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from .common import append, exists, log, path, read
from .config import BASELINE_TS

FEEDS = {
    "production": ["production_orders", "production_changes"],
    "sales": ["dealer_sales", "sales_changes"],
}


class ReconciliationError(RuntimeError):
    pass


def _clean_key(c):
    return F.upper(F.regexp_replace(F.col(c), r"\s", ""))


def _bronze(spark, root, source):
    p = path(root, "bronze", source)
    return read(spark, p) if exists(spark, p) else None


def _latest_from_source(spark, root, feed, keys, columns):
    """Replay every accepted source row, in change order, and keep the last one per key."""
    quarantined = read(spark, path(root, "silver", "quarantine")).select(F.col("row_id").alias("_row_id"))
    parts = None
    for source in FEEDS[feed]:
        raw = _bronze(spark, root, source)
        if raw is None:
            continue
        raw = raw.join(quarantined, "_row_id", "left_anti")
        ts = (F.to_timestamp(F.trim("change_timestamp")) if "change_timestamp" in raw.columns
              else F.lit(BASELINE_TS).cast("timestamp"))
        cols = [F.trim(F.col(next(n for n in names if n in raw.columns))).alias(out)
                if any(n in raw.columns for n in names) else F.lit(default).alias(out)
                for out, (names, default) in columns.items()]
        df = raw.select(*[_clean_key(k).alias(k) for k in keys], *cols, ts.alias("ts"),
                        F.upper(F.substring(F.trim("_operation_type"), 1, 1)).alias("op"), "_row_id")
        parts = df if parts is None else parts.unionByName(df)
    w = Window.partitionBy(*keys).orderBy(F.col("ts").desc(), "_row_id")
    return parts.withColumn("rn", F.row_number().over(w)).where("rn = 1 AND op <> 'D'")


def production(spark, root):
    src = _latest_from_source(spark, root, "production", ["production_order_id", "vin"], {
        "status": (["status"], "Completed"), "units": (["units_produced"], None),
        "hours": (["actual_hours"], None)}).where(
        "lower(status) = 'completed' AND cast(units as double) > 0")
    silver = read(spark, path(root, "silver", "production_orders")).where(
        "NOT is_deleted AND status = 'Completed' AND units_produced > 0")
    gold = read(spark, path(root, "gold", "fact_production"))

    def total(df, units, hours):
        r = df.agg(F.count("*"), F.sum(F.col(units).cast("decimal(18,2)")),
                   F.sum(F.col(hours).cast("decimal(18,2)"))).first()
        return r[0], float(r[1] or 0), float(r[2] or 0)
    a = total(src, "units", "hours")
    b = total(silver, "units_produced", "actual_hours")
    c = total(gold, "Units_Produced", "Actual_Hours")
    return [("production_counts", m, a[i], b[i], c[i])
            for i, m in enumerate(("completed_orders", "units_produced", "actual_hours"))]


def sales(spark, root):
    src = _latest_from_source(spark, root, "sales", ["invoice_id", "invoice_line_no"], {
        "invoice_date": (["invoice_date"], None), "currency": (["currency"], None),
        "gross": (["gross_amount", "gross_sales_amount"], None),
        "discount": (["discount_amount"], "0"), "net": (["net_sales_amount"], None)})
    measures = ("lines", "gross", "discount", "net")

    def grouped(df, date, cur, g, d, n, prefix):
        m = "decimal(18,2)"
        return df.groupBy(F.date_format(F.col(date).cast("date"), "yyyy-MM-dd").alias("d"),
                          F.upper(F.col(cur)).alias("c")).agg(
            F.count("*").cast("double").alias(prefix + "lines"),
            *[F.sum(F.coalesce(F.col(x).cast(m), F.lit(0).cast(m))).cast("double").alias(prefix + y)
              for x, y in ((g, "gross"), (d, "discount"), (n, "net"))])
    silver = read(spark, path(root, "silver", "sales")).where("NOT is_deleted")
    gold = read(spark, path(root, "gold", "fact_sales")).join(
        read(spark, path(root, "gold", "dim_date")).select("Date_Key", "Full_Date"), "Date_Key", "left")
    joined = (grouped(src, "invoice_date", "currency", "gross", "discount", "net", "a_")
              .join(grouped(silver, "invoice_date", "currency", "gross_amount", "discount_amount",
                            "net_sales_amount", "b_"), ["d", "c"], "full")
              .join(grouped(gold, "Full_Date", "Currency", "Gross_Amount", "Discount_Amount",
                            "Net_Sales_Amount", "c_"), ["d", "c"], "full").na.fill(0.0).collect())
    return [("sales_totals", f"{m} | {r['d']} | {r['c']}", r["a_" + m], r["b_" + m], r["c_" + m])
            for r in joined for m in measures]


def keys_resolve(spark, root):
    """Every fact key must exist in its dimension, otherwise a join would lose rows."""
    out = []
    for fact, dims in (("fact_production", ("date", "vehicle", "plant", "defect")),
                       ("fact_sales", ("date", "vehicle", "dealer"))):
        f = read(spark, path(root, "gold", fact))
        for d in dims:
            k = f"{d.title()}_Key"
            orphans = f.join(read(spark, path(root, "gold", f"dim_{d}")).select(k), k, "left_anti").count()
            out.append(("foreign_keys", f"{fact}.{k} without a match", 0, 0, orphans))
    return out


def run(spark, root, batch_id, run_ts, run_id, silver_stats, gold_actions):
    checks = [("rows_accounted_for", s["source"], s["source_rows"],
               s["valid"] + s["quarantined"], s["valid"] + s["quarantined"]) for s in silver_stats]
    checks += production(spark, root) + sales(spark, root) + keys_resolve(spark, root)
    rows = [(run_id, batch_id, c, m, float(a), float(b), float(g),
             "PASS" if abs(a - b) <= 0.01 and abs(a - g) <= 0.01 else "FAIL")
            for c, m, a, b, g in checks]
    append(spark.createDataFrame(rows, "run_id string, batch_id string, check_name string, "
                                 "metric string, source_value double, silver_value double, "
                                 "gold_value double, status string")
           .withColumn("checked_at", F.lit(run_ts)), path(root, "audit", "reconciliation"))

    # Day-over-day CDC counts: what the source said, against what actually changed in Gold.
    cdc = []
    for feed, fact in (("production", "fact_production"), ("sales", "fact_sales")):
        ops, q = {}, 0
        for source in FEEDS[feed]:
            raw = _bronze(spark, root, source)
            if raw is not None:
                for op, n in (raw.where(F.col("_batch_id") == batch_id)
                              .groupBy(F.upper(F.substring("_operation_type", 1, 1))).count().collect()):
                    ops[op] = ops.get(op, 0) + n
            q += sum(s["quarantined"] for s in silver_stats if s["source"] == source)
        g = gold_actions[fact]
        cdc.append((run_id, batch_id, feed, ops.get("I", 0), ops.get("U", 0), ops.get("D", 0), q,
                    g["inserted"], g["updated"], g["deleted"]))
    append(spark.createDataFrame(cdc, "run_id string, batch_id string, source string, "
                                 "source_inserts int, source_updates int, source_deletes int, "
                                 "quarantined int, gold_inserted int, gold_updated int, gold_deleted int")
           .withColumn("load_ts", F.lit(run_ts)), path(root, "audit", "cdc_daily"))

    failed = [r for r in rows if r[-1] == "FAIL"]
    log("reconciliation", batch_id=batch_id, checks=len(rows), failed=len(failed), cdc=[c[2:] for c in cdc])
    if failed:
        raise ReconciliationError("; ".join(f"{r[2]}[{r[3]}] source={r[4]} silver={r[5]} gold={r[6]}"
                                            for r in failed[:10]))
    return rows
