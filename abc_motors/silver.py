"""SILVER: standardise, validate, de-duplicate, then MERGE on the business key.

Every Bronze row ends up in exactly one place: kept, or in quarantine with a reason.
"""
from functools import reduce

from pyspark.sql import Window
from pyspark.sql import functions as F

from .bronze import write_quarantine
from .common import count_by, create_if_missing, exists, log, path, read, row_hash
from .config import AUDIT_DDL, BASELINE_TS, ORDER_STATUSES, REPORTING_CURRENCY, SILVER

OPS = {"I": "INSERT", "INSERT": "INSERT", "U": "UPDATE", "UPDATE": "UPDATE",
       "D": "DELETE", "DELETE": "DELETE"}


# ---------- small column helpers ----------
def text(c):
    t = F.trim(F.col(c))
    return F.when(t != "", t)                     # blank becomes NULL


def code(c):
    return F.upper(text(c))


def vin(c="vin"):
    return F.upper(F.regexp_replace(F.col(c), r"\s", ""))


def bad(c, typ):
    """The source had a value, but it is not a valid number or date."""
    return text(c).isNotNull() & text(c).cast(typ).isNull()


def whole(c):
    """Reads 1 and 1.0 as 1; 1.5 becomes NULL instead of being silently cut to 1."""
    d = text(c).cast("decimal(18,4)")
    return F.when(d == F.floor(d), d.cast("int"))


def vin_rule():
    return F.col("vin").isNull() | ~F.col("vin").rlike("^[A-Z0-9]{17}$"), "INVALID_VIN"


def missing(*cols):
    return [(F.col(c).isNull(), f"MISSING_{c.upper()}") for c in cols]


# ---------- one function per source: returns (dataframe, business columns, rules) ----------
# A rule is (condition that means the row is wrong, reason). Rules marked `live` are not
# applied to DELETE rows, which only need a valid key.
def _master(df, mapping, keys, extra=()):
    for out, expr in mapping.items():
        df = df.withColumn("n_" + out, expr)
    df = _rename(df, mapping)
    return df, list(mapping), missing(*keys) + list(extra), []


def _rename(df, mapping):
    meta = [c for c in df.columns if c.startswith("_")]
    return df.select(*meta, *[F.col("n_" + c).alias(c) for c in mapping])


def vehicles(df):
    df, cols, _, live = _master(df, {
        "vin": vin(), "model_code": code("model_code"), "variant": F.initcap(text("variant")),
        "engine_type": text("engine_type"), "fuel_type": F.initcap(text("fuel_type")),
        "model_year": whole("model_year")}, ["vin"])
    return df, cols, [vin_rule(), *missing("model_code")], live


def plants(df):
    return _master(df, {"plant_code": code("plant_code"), "plant_name": text("plant_name"),
                        "city": text("city"), "state": text("state"), "country": text("country"),
                        "capacity": whole("daily_capacity_units")}, ["plant_code"])


def dealers(df):
    return _master(df, {"dealer_code": code("dealer_code"), "dealer_name": text("dealer_name"),
                        "region": F.initcap(text("region")), "city": text("city"),
                        "state": text("state")}, ["dealer_code"])


def models(df):
    return _master(df, {"model_code": code("model_code"), "model_name": text("model_name"),
                        "body_type": text("body_type")}, ["model_code"])


def calendar(df):
    return _master(df, {"full_date": text("full_date").cast("date"), "date_key": whole("date_key"),
                        **{c: whole(c) for c in ("day", "month", "quarter", "year", "week")}},
                   ["full_date", "date_key"])


def _production_rules():
    done = F.col("status") == "Completed"
    return [vin_rule(), *missing("production_order_id")], [
        *missing("plant_code"),
        (F.col("status").isNull() | ~F.col("status").isin(*ORDER_STATUSES), "INVALID_STATUS"),
        (done & F.col("completion_date").isNull(), "COMPLETED_WITHOUT_COMPLETION_DATE"),
        (done & F.col("units_produced").isNull(), "MISSING_UNITS_PRODUCED"),
        (F.col("units_produced") < 0, "NEGATIVE_UNITS"),
        (F.col("actual_hours") < 0, "NEGATIVE_HOURS"),
    ]


def production_orders(df):
    m = {"production_order_id": code("production_order_id"), "vin": vin(),
         "plant_code": code("plant_code"), "planned_start": text("planned_start").cast("timestamp"),
         "planned_completion": text("planned_completion").cast("timestamp"),
         "actual_start": text("actual_start").cast("timestamp"),
         "actual_completion": text("actual_completion").cast("timestamp"),
         "completion_date": text("actual_completion").cast("date"),
         "status": F.initcap(text("status")), "units_produced": whole("units_produced"),
         "standard_hours": text("standard_hours").cast("decimal(10,2)"),
         "actual_hours": text("actual_hours").cast("decimal(10,2)")}
    df = df.withColumn("_bad", bad("actual_start", "timestamp") | bad("actual_completion", "timestamp")
                       | bad("actual_hours", "decimal(10,2)"))
    for out, e in m.items():
        df = df.withColumn("n_" + out, e)
    always, live = _production_rules()
    live += [(F.col("_bad"), "UNPARSEABLE_DATE_OR_NUMBER"),
             (F.col("actual_completion") < F.col("actual_start"), "COMPLETION_BEFORE_START")]
    return _rename(df, m), list(m), always, live


def production_changes(df):
    m = {"production_order_id": code("production_order_id"), "vin": vin(),
         "plant_code": code("plant_code"), "completion_date": text("completion_date").cast("date"),
         "status": F.lit("Completed"),            # this feed only carries completed production
         "units_produced": whole("units_produced"),
         "actual_hours": text("actual_hours").cast("decimal(10,2)"),
         "rework_hours": text("rework_hours").cast("decimal(10,2)"),
         "defect_count": whole("defect_count"),
         "primary_defect_code": code("primary_defect_code"),
         "first_pass_flag": whole("first_pass_flag")}
    df = df.withColumn("_bad", bad("completion_date", "date") | bad("actual_hours", "decimal(10,2)")
                       | bad("rework_hours", "decimal(10,2)") | bad("defect_count", "int"))
    for out, e in m.items():
        df = df.withColumn("n_" + out, e)
    always, live = _production_rules()
    live += [(F.col("_bad"), "UNPARSEABLE_DATE_OR_NUMBER"),
             (F.col("defect_count") < 0, "NEGATIVE_DEFECT_COUNT"),
             (F.col("rework_hours") < 0, "NEGATIVE_REWORK_HOURS"),
             (F.col("first_pass_flag").isNotNull() & ~F.col("first_pass_flag").isin(0, 1),
              "INVALID_FIRST_PASS_FLAG"),
             ((F.col("first_pass_flag") == 1) & ((F.col("defect_count") > 0)
              | (F.col("rework_hours") > 0)), "FIRST_PASS_WITH_DEFECT_OR_REWORK")]
    return _rename(df, m), list(m), always, live


def _sales(df, qty, gross):
    money = "decimal(18,2)"
    m = {"invoice_id": code("invoice_id"), "invoice_line_no": whole("invoice_line_no"),
         "vin": vin(), "dealer_code": code("dealer_code"),
         "invoice_date": text("invoice_date").cast("date"), "units_sold": whole(qty),
         "gross_amount": text(gross).cast(money),
         "discount_amount": F.coalesce(text("discount_amount"), F.lit("0")).cast(money),
         "net_sales_amount": text("net_sales_amount").cast(money), "currency": code("currency"),
         "sale_type": F.when(whole(qty) < 0, "RETURN").otherwise("SALE")}
    for out, e in m.items():
        df = df.withColumn("n_" + out, e)
    g, d, n = F.col("gross_amount"), F.col("discount_amount"), F.col("net_sales_amount")
    sign = F.signum(F.col("units_sold"))
    live = [*missing("dealer_code", "invoice_date", "gross_amount", "net_sales_amount"),
            (F.col("units_sold").isNull() | (F.col("units_sold") == 0), "INVALID_QUANTITY"),
            (g * sign < 0, "AMOUNT_SIGN_DOES_NOT_MATCH_QUANTITY"),
            (d.isNull() | (d * sign < 0) | (F.abs(d) > F.abs(g)), "INVALID_DISCOUNT"),
            (F.abs(g - d - n) > 0.01, "NET_NOT_EQUAL_GROSS_MINUS_DISCOUNT"),
            (F.col("currency").isNull() | (F.col("currency") != REPORTING_CURRENCY),
             "UNSUPPORTED_CURRENCY")]
    return (_rename(df, m), list(m),
            [vin_rule(), *missing("invoice_id", "invoice_line_no")], live)


def dealer_sales(df):
    return _sales(df, "quantity", "gross_sales_amount")


def sales_changes(df):
    return _sales(df, "units_sold", "gross_amount")


def quality_inspections(df):
    for optional in ("inspection_ts", "defect_code"):
        if optional not in df.columns:
            df = df.withColumn(optional, F.lit(None).cast("string"))
    outcome = code("inspection_outcome")
    m = {"inspection_id": code("inspection_id"), "vin": vin(),
         "production_order_id": code("production_order_id"),
         "inspection_ts": text("inspection_ts").cast("timestamp"),
         "defect_count": whole("defect_count"),
         "inspection_outcome": F.when(outcome.isin("PASS", "PASSED", "OK"), "PASS")
                                .when(outcome.isin("FAIL", "FAILED"), "FAIL")
                                .when(outcome.isin("REWORK", "REWORKED"), "REWORK"),
         "rework_hours": F.coalesce(text("rework_hours"), F.lit("0")).cast("decimal(10,2)"),
         "defect_code": code("defect_code")}
    for out, e in m.items():
        df = df.withColumn("n_" + out, e)
    live = [*missing("inspection_outcome", "defect_count", "rework_hours"),
            (F.col("defect_count") < 0, "NEGATIVE_DEFECT_COUNT"),
            (F.col("rework_hours") < 0, "NEGATIVE_REWORK_HOURS")]
    return (_rename(df, m), list(m),
            [vin_rule(), *missing("inspection_id", "production_order_id")], live)


# source -> (Silver table it feeds, cleaning function). Order matters only for readability.
FEEDS = {
    "vehicle_master": ("vehicles", vehicles), "plant_master": ("plants", plants),
    "dealer_master": ("dealers", dealers), "model_catalog": ("models", models),
    "calendar": ("calendar", calendar),
    "production_orders": ("production_orders", production_orders),
    "production_changes": ("production_orders", production_changes),
    "dealer_sales": ("sales", dealer_sales), "sales_changes": ("sales", sales_changes),
    "quality_inspections": ("quality_inspections", quality_inspections),
}


def clean(raw, source):
    """Split one batch of one source into (good rows, quarantined rows, business columns)."""
    table, fn = FEEDS[source]
    keys, _ = SILVER[table]
    raw_ts = text("change_timestamp") if "change_timestamp" in raw.columns else F.lit(None)
    has_ts = "change_timestamp" in raw.columns
    mapping = F.create_map(*[F.lit(x) for kv in OPS.items() for x in kv])
    raw = (raw.withColumn("_op", mapping[F.upper(F.trim(F.col("_operation_type")))])
              .withColumn("_change_ts", raw_ts.cast("timestamp") if has_ts
                          else F.lit(BASELINE_TS).cast("timestamp")))
    df, cols, always, live = fn(raw)
    always = always + [(F.col("_op").isNull(), "INVALID_OPERATION"),
                       (F.col("_change_ts").isNull(), "INVALID_CHANGE_TIMESTAMP")]
    not_delete = F.coalesce(F.col("_op") != "DELETE", F.lit(True))
    checks = ([F.when(F.coalesce(c, F.lit(False)), F.lit(r)) for c, r in always]
              + [F.when(F.coalesce(c, F.lit(False)) & not_delete, F.lit(r)) for c, r in live])
    df = df.withColumn("_error", F.concat_ws("; ", *checks)).cache()

    # Latest change per business key wins; the others are recorded, not silently dropped.
    w = Window.partitionBy(*keys).orderBy(F.col("_change_ts").desc(), F.col("_row_id"))
    ranked = (df.where("_error = ''").withColumn("_rn", F.row_number().over(w))
                .withColumn("_latest", F.max("_change_ts").over(Window.partitionBy(*keys))))
    good = ranked.where("_rn = 1").drop("_rn", "_latest", "_error")
    extra = (ranked.where("_rn > 1").withColumn("_error", F.when(
        F.col("_change_ts") == F.col("_latest"), "DUPLICATE_RECORD")
        .otherwise("SUPERSEDED_BY_LATER_CHANGE")).drop("_rn", "_latest"))
    rejected = df.where("_error <> ''").unionByName(extra).select(
        F.col("_row_id").alias("row_id"), F.col("_source_system").alias("source_system"),
        F.concat_ws("|", *[F.coalesce(F.col(k).cast("string"), F.lit("<missing>")) for k in keys])
         .alias("record_identifier"),
        F.col("_error").alias("error_reason"), F.col("_batch_id").alias("batch_id"),
        F.col("_source_file_name").alias("source_file_name"),
        F.col("_ingestion_timestamp").alias("ingestion_timestamp"),
        F.col("_raw_record").alias("raw_record"))
    return good, rejected, cols


def upsert(spark, good, root, table, cols, run_ts):
    """Idempotent MERGE. A row is applied only if it is newer than what we already hold."""
    keys, ddl = SILVER[table]
    target = path(root, "silver", table)
    create_if_missing(spark, target, f"{ddl}, {AUDIT_DDL}")
    staged = good.select(*cols, F.col("_op").alias("op"), F.col("_change_ts").alias("change_ts"),
                         row_hash(cols + ["_op"]).alias("row_hash"),
                         F.col("_batch_id").alias("batch_id"),
                         F.col("_source_system").alias("source_system")).cache()

    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    newer = "(s.change_ts > t.change_ts OR (s.change_ts = t.change_ts AND s.row_hash <> t.row_hash))"
    t = read(spark, target).select(*keys, F.col("change_ts").alias("t_ts"),
                                   F.col("row_hash").alias("t_hash"))
    applies = reduce(lambda a, b: a | b, [
        F.col("t_ts").isNull(), F.col("change_ts") > F.col("t_ts"),
        (F.col("change_ts") == F.col("t_ts")) & (F.col("row_hash") != F.col("t_hash"))])
    actions = count_by(staged.join(t, list(keys), "left").withColumn(
        "action", F.when(~applies, "UNCHANGED").when(F.col("op") == "DELETE", "DELETED")
        .when(F.col("t_ts").isNull(), "INSERTED").otherwise("UPDATED")), "action")

    staged.createOrReplaceTempView("staged")
    ts = f"timestamp'{run_ts:%Y-%m-%d %H:%M:%S.%f}'"
    audit = ("t.change_ts = s.change_ts, t.row_hash = s.row_hash, t.batch_id = s.batch_id, "
             f"t.source_system = s.source_system, t.updated_at = {ts}")
    # Only columns present in this file are set. A Day 2 update therefore keeps the planned
    # dates that only the Day 1 file carried.
    sets = ", ".join(f"t.{c} = s.{c}" for c in cols if c not in keys)
    audit_cols = ["change_ts", "row_hash", "batch_id", "source_system"]
    spark.sql(f"""
        MERGE INTO delta.`{target}` t USING staged s ON {on}
        WHEN MATCHED AND {newer} AND s.op = 'DELETE' THEN UPDATE SET t.is_deleted = true, {audit}
        WHEN MATCHED AND {newer} THEN UPDATE SET {sets}, t.is_deleted = false, {audit}
        WHEN NOT MATCHED THEN INSERT ({', '.join(cols + audit_cols)}, is_deleted, created_at, updated_at)
          VALUES ({', '.join('s.' + c for c in cols + audit_cols)}, s.op = 'DELETE', {ts}, {ts})""")
    staged.unpersist()
    return actions


def run(spark, root, batch_id, run_ts):
    for table, (_, ddl) in SILVER.items():       # so Gold can always read every table
        create_if_missing(spark, path(root, "silver", table), f"{ddl}, {AUDIT_DDL}")
    stats = []
    for source, (table, _) in FEEDS.items():
        src = path(root, "bronze", source)
        if not exists(spark, src):
            continue
        raw = read(spark, src).where(F.col("_batch_id") == batch_id).cache()
        n = raw.count()
        if n == 0:
            continue
        good, rejected, cols = clean(raw, source)
        good, rejected = good.cache(), rejected.cache()
        write_quarantine(rejected, root, batch_id, source)
        actions = upsert(spark, good, root, table, cols, run_ts)
        stat = {"source": source, "source_rows": n, "valid": good.count(),
                "quarantined": rejected.count()}
        log("silver_loaded", batch_id=batch_id, table=table, **stat, **actions)
        stats.append(stat)
    return stats
