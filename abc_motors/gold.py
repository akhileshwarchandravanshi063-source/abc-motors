"""GOLD: exactly five dimensions and two facts.

Dimensions load first, because each fact row needs the surrogate keys they hand out.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from .common import append, count_by, create_if_missing, exists, log, path, read, row_hash

UNKNOWN, NO_DEFECT = -1, 0
DIM_AUDIT = "Is_Inferred boolean, Row_Hash string, Created_At timestamp, Updated_At timestamp"

DIMS = {   # table: (surrogate key, business key, columns)
    "dim_date": ("Date_Key", "Full_Date",
                 "Date_Key int, Full_Date date, Day int, Month int, Quarter int, Year int, Week int"),
    "dim_vehicle": ("Vehicle_Key", "VIN",
                    "Vehicle_Key int, VIN string, Model_Code string, Model_Name string, "
                    "Variant string, Fuel_Type string, Model_Year int"),
    "dim_plant": ("Plant_Key", "Plant_Code",
                  "Plant_Key int, Plant_Code string, Plant_Name string, City string, "
                  "State string, Country string, Capacity int"),
    "dim_dealer": ("Dealer_Key", "Dealer_Code",
                   "Dealer_Key int, Dealer_Code string, Dealer_Name string, Region string, "
                   "City string, State string"),
    "dim_defect": ("Defect_Key", "Defect_Code",
                   "Defect_Key int, Defect_Code string, Defect_Category string, "
                   "Severity string, Defect_Description string"),
}
FACT_AUDIT = "Row_Hash string, Batch_ID string, Created_At timestamp, Updated_At timestamp"
FACTS = {   # table: (merge key, partition column, columns)
    "fact_production": (("Production_Order_ID", "Vehicle_Key"), "Completion_Month",
        "Date_Key int, Vehicle_Key int, Plant_Key int, Defect_Key int, "
        "Production_Order_ID string, Units_Produced int, Actual_Hours decimal(10,2), "
        "Rework_Hours decimal(10,2), Defect_Count int, First_Pass_Flag int, "
        "Cycle_Time_Days int, Completion_Month int"),
    "fact_sales": (("Invoice_ID", "Line_No"), "Invoice_Month",
        "Date_Key int, Vehicle_Key int, Dealer_Key int, Invoice_ID string, Line_No int, "
        "Sale_Type string, Units_Sold int, Gross_Amount decimal(18,2), "
        "Discount_Amount decimal(18,2), Net_Sales_Amount decimal(18,2), Currency string, "
        "Invoice_Month int"),
}


def _cols(ddl):
    return [c.strip().split(" ")[0] for c in ddl.replace("(10,2)", "").replace("(18,2)", "").split(",")]


# ---------- dimensions ----------
def _with_inferred(master, code, used):
    """Master rows, plus a placeholder for any code a fact uses before its master arrives.

    The placeholder keeps its surrogate key when the real master row turns up, so the facts
    that already point at it do not need to be rewritten.
    """
    master = master.withColumn("Is_Inferred", F.lit(False))
    ghosts = (used.where(F.col(code).isNotNull()).distinct().join(master, code, "left_anti")
                  .withColumn("Is_Inferred", F.lit(True)))
    return master.unionByName(ghosts, allowMissingColumns=True)


def _dimension_rows(s):
    po, sales = s["production_orders"], s["sales"]
    live = {k: v.where("NOT is_deleted") for k, v in s.items()}

    used_vins = po.select("vin").union(sales.select("vin"))
    vehicle = _with_inferred(live["vehicles"], "vin", used_vins).alias("v").join(
        live["models"].alias("m"), F.col("v.model_code") == F.col("m.model_code"), "left").select(
        F.col("v.vin").alias("VIN"), F.col("v.model_code").alias("Model_Code"),
        F.col("m.model_name").alias("Model_Name"), F.col("v.variant").alias("Variant"),
        F.col("v.fuel_type").alias("Fuel_Type"), F.col("v.model_year").alias("Model_Year"),
        "Is_Inferred")
    plant = _with_inferred(live["plants"], "plant_code", po.select("plant_code")).select(
        F.col("plant_code").alias("Plant_Code"), F.col("plant_name").alias("Plant_Name"),
        F.col("city").alias("City"), F.col("state").alias("State"),
        F.col("country").alias("Country"), F.col("capacity").alias("Capacity"), "Is_Inferred")
    dealer = _with_inferred(live["dealers"], "dealer_code", sales.select("dealer_code")).select(
        F.col("dealer_code").alias("Dealer_Code"), F.col("dealer_name").alias("Dealer_Name"),
        F.col("region").alias("Region"), F.col("city").alias("City"),
        F.col("state").alias("State"), "Is_Inferred")

    # No defect master was supplied, so severity is labelled as such, not made up.
    codes = po.select(F.col("primary_defect_code").alias("c")).union(
        s["quality_inspections"].select(F.col("defect_code").alias("c")))
    defect = codes.where("c IS NOT NULL AND c <> 'NONE'").distinct().select(
        F.col("c").alias("Defect_Code"), F.initcap("c").alias("Defect_Category"),
        F.lit("Not supplied").alias("Severity"),
        F.concat(F.initcap("c"), F.lit(" defect")).alias("Defect_Description"),
        F.lit(True).alias("Is_Inferred"))

    d = F.col("full_date")
    used_dates = po.select(F.col("completion_date").alias("full_date")).union(
        sales.select(F.col("invoice_date").alias("full_date")))
    dates = _with_inferred(live["calendar"], "full_date", used_dates).select(
        F.date_format(d, "yyyyMMdd").cast("int").alias("Date_Key"), d.alias("Full_Date"),
        F.dayofmonth(d).alias("Day"), F.month(d).alias("Month"), F.quarter(d).alias("Quarter"),
        F.year(d).alias("Year"), F.weekofyear(d).alias("Week"), "Is_Inferred")
    return {"dim_date": dates, "dim_vehicle": vehicle, "dim_plant": plant,
            "dim_dealer": dealer, "dim_defect": defect}


def _special_members(spark, name, ddl):
    """'Unknown' (-1) everywhere, and 'No Defect' (0) in Dim_Defect. Facts never join to nothing."""
    key, business, _ = DIMS[name]
    values = {"dim_defect": [(UNKNOWN, "UNKNOWN", "Unknown", "Unknown", "Not inspected or not recorded"),
                             (NO_DEFECT, "NONE", "No Defect", "None", "Inspected, no defect found")]}
    cols = _cols(ddl)
    if name in values:
        rows = values[name]
    else:
        text = {c.strip().split(" ")[0] for c in ddl.split(",") if c.strip().endswith("string")}
        rows = [tuple(UNKNOWN if c == key else "UNKNOWN" if c == business and c in text
                      else "Unknown" if c in text else None for c in cols)]
    return spark.createDataFrame(rows, ddl).withColumn("Is_Inferred", F.lit(False))


def load_dimension(spark, root, name, rows, run_ts):
    key, business, ddl = DIMS[name]
    target, cols = path(root, "gold", name), _cols(ddl)
    if not exists(spark, target):
        create_if_missing(spark, target, f"{ddl}, {DIM_AUDIT}")
        seed = _special_members(spark, name, ddl)
        append(seed.withColumn("Row_Hash", F.lit("special")).withColumn("Created_At", F.lit(run_ts))
                   .withColumn("Updated_At", F.lit(run_ts)), target)
    current = read(spark, target).select(F.col(key).alias("k"), F.col(business).alias("b")).cache()
    attrs = [c for c in cols if c not in (key, business)] + ["Is_Inferred"]
    if key in rows.columns:                               # Date_Key comes from the date itself
        staged = rows
    else:
        start = max(current.agg(F.max("k")).first()[0], 0)   # existing keys are never reused
        known = rows.join(current, F.col(business) == F.col("b")).drop("b").withColumnRenamed("k", key)
        new = rows.join(current, F.col(business) == F.col("b"), "left_anti").withColumn(
            key, (F.row_number().over(Window.orderBy(business)) + F.lit(start)).cast("int"))
        staged = known.unionByName(new)
    staged = staged.withColumn("Row_Hash", row_hash(attrs)).localCheckpoint()
    staged.createOrReplaceTempView("staged_dim")
    ts = f"timestamp'{run_ts:%Y-%m-%d %H:%M:%S.%f}'"
    every = cols + ["Is_Inferred", "Row_Hash"]
    spark.sql(f"""
        MERGE INTO delta.`{target}` t USING staged_dim s ON t.{business} = s.{business}
        WHEN MATCHED AND t.Row_Hash <> s.Row_Hash THEN UPDATE SET
          {', '.join(f't.{c} = s.{c}' for c in attrs + ['Row_Hash'])}, t.Updated_At = {ts}
        WHEN NOT MATCHED THEN INSERT ({', '.join(every)}, Created_At, Updated_At)
          VALUES ({', '.join('s.' + c for c in every)}, {ts}, {ts})""")
    log("dimension_loaded", table=name, rows=read(spark, target).count())


# ---------- facts ----------
def _watermark(spark, root, fact):
    p = path(root, "audit", "watermarks")
    create_if_missing(spark, p, "fact string, watermark timestamp, recorded_at timestamp")
    return read(spark, p).where(F.col("fact") == fact).agg(F.max("watermark")).first()[0]


def _changed(df, watermark):
    return df if watermark is None else df.where(F.col("updated_at") > F.lit(watermark))


def _key(spark, root, dim, code_col):
    key, business, _ = DIMS[dim]
    return (read(spark, path(root, "gold", dim)).select(F.col(business).alias(code_col),
                                                        F.col(key).alias(key)))


def inspections_per_order(qi):
    """Roll inspections up to one row per order + VIN BEFORE joining to production.

    Joining first would repeat the production row once per inspection and double its hours.
    """
    k = ["production_order_id", "vin"]
    order = F.struct(F.col("inspection_ts").isNull(), F.col("inspection_ts"), F.col("inspection_id"))
    firsts = F.min_by(F.struct("inspection_outcome", "defect_count", "rework_hours"), order)
    coded = F.when(F.col("defect_count") > 0, F.col("defect_code"))
    return qi.where("NOT is_deleted").groupBy(*k).agg(
        F.sum("defect_count").cast("int").alias("q_defects"),
        F.sum("rework_hours").cast("decimal(10,2)").alias("q_rework"),
        firsts.alias("first"),
        # No severity was supplied, so the primary defect is the one with the highest count.
        F.max_by(coded, F.when(coded.isNotNull(), F.col("defect_count"))).alias("q_code"),
    ).select(*k, "q_defects", "q_rework", "q_code",
             F.when((F.col("first.inspection_outcome") == "PASS") & (F.col("first.defect_count") == 0)
                    & (F.col("first.rework_hours") == 0), 1).otherwise(0).alias("q_first_pass"))


def production_rows(spark, root, s, watermark):
    k = ["production_order_id", "vin"]
    po, qi = s["production_orders"], s["quality_inspections"]
    touched = _changed(po, watermark).select(*k).union(_changed(qi, watermark).select(*k)).distinct()
    # Measures sent on the production record win; otherwise they come from the inspections.
    # Neither present means "not inspected", which stays NULL: it is not zero defects.
    df = po.join(touched, k).join(inspections_per_order(qi), k, "left")
    defects = F.coalesce("defect_count", "q_defects")
    dcode = F.coalesce("primary_defect_code", "q_code")
    df = (df.withColumn("Defect_Count", defects)
            .withColumn("Rework_Hours", F.coalesce("rework_hours", "q_rework"))
            .withColumn("First_Pass_Flag", F.coalesce("first_pass_flag", "q_first_pass"))
            .withColumn("d_code", F.when(defects == 0, "NONE").when(defects > 0, dcode)))
    df = (df.join(_key(spark, root, "dim_vehicle", "vin"), "vin", "left")
            .join(_key(spark, root, "dim_plant", "plant_code"), "plant_code", "left")
            .join(_key(spark, root, "dim_defect", "d_code"), "d_code", "left"))
    active = (~F.col("is_deleted")) & (F.col("status") == "Completed") & (F.col("units_produced") > 0)
    unknown = F.lit(UNKNOWN)
    return df.select(
        F.date_format("completion_date", "yyyyMMdd").cast("int").alias("Date_Key"),
        F.coalesce("Vehicle_Key", unknown).alias("Vehicle_Key"),
        F.coalesce("Plant_Key", unknown).alias("Plant_Key"),
        F.coalesce("Defect_Key", unknown).alias("Defect_Key"),
        F.col("production_order_id").alias("Production_Order_ID"),
        F.col("units_produced").alias("Units_Produced"), F.col("actual_hours").alias("Actual_Hours"),
        "Rework_Hours", "Defect_Count", "First_Pass_Flag",
        F.datediff("completion_date", F.to_date("actual_start")).alias("Cycle_Time_Days"),
        F.date_format("completion_date", "yyyyMM").cast("int").alias("Completion_Month"),
        F.col("batch_id").alias("Batch_ID"), active.alias("keep"),
        F.col("updated_at").alias("silver_ts"))


def sales_rows(spark, root, s, watermark):
    df = (_changed(s["sales"], watermark)
          .join(_key(spark, root, "dim_vehicle", "vin"), "vin", "left")
          .join(_key(spark, root, "dim_dealer", "dealer_code"), "dealer_code", "left"))
    return df.select(
        F.date_format("invoice_date", "yyyyMMdd").cast("int").alias("Date_Key"),
        F.coalesce("Vehicle_Key", F.lit(UNKNOWN)).alias("Vehicle_Key"),
        F.coalesce("Dealer_Key", F.lit(UNKNOWN)).alias("Dealer_Key"),
        F.col("invoice_id").alias("Invoice_ID"), F.col("invoice_line_no").alias("Line_No"),
        F.col("sale_type").alias("Sale_Type"), F.col("units_sold").alias("Units_Sold"),
        F.col("gross_amount").alias("Gross_Amount"), F.col("discount_amount").alias("Discount_Amount"),
        F.col("net_sales_amount").alias("Net_Sales_Amount"), F.col("currency").alias("Currency"),
        F.date_format("invoice_date", "yyyyMM").cast("int").alias("Invoice_Month"),
        F.col("batch_id").alias("Batch_ID"), (~F.col("is_deleted")).alias("keep"),
        F.col("updated_at").alias("silver_ts"))


def load_fact(spark, root, name, rows, run_ts):
    keys, _, ddl = FACTS[name]
    target, cols = path(root, "gold", name), _cols(ddl)
    staged = rows.withColumn("Row_Hash", row_hash(cols)).localCheckpoint()
    t = read(spark, target).select(*keys, F.col("Row_Hash").alias("t_hash"))
    actions = count_by(staged.join(t, list(keys), "left").withColumn(
        "action", F.when(~F.col("keep") & F.col("t_hash").isNotNull(), "deleted")
        .when(~F.col("keep"), "not_in_gold").when(F.col("t_hash").isNull(), "inserted")
        .when(F.col("t_hash") != F.col("Row_Hash"), "updated").otherwise("unchanged")), "action")
    staged.createOrReplaceTempView("staged_fact")
    ts = f"timestamp'{run_ts:%Y-%m-%d %H:%M:%S.%f}'"
    every = cols + ["Row_Hash", "Batch_ID"]
    # Cancelled and deleted rows leave Gold but stay in Silver, flagged, for audit.
    spark.sql(f"""
        MERGE INTO delta.`{target}` t USING staged_fact s
          ON {' AND '.join(f't.{k} = s.{k}' for k in keys)}
        WHEN MATCHED AND NOT s.keep THEN DELETE
        WHEN MATCHED AND t.Row_Hash <> s.Row_Hash THEN UPDATE SET
          {', '.join(f't.{c} = s.{c}' for c in every if c not in keys)}, t.Updated_At = {ts}
        WHEN NOT MATCHED AND s.keep THEN INSERT ({', '.join(every)}, Created_At, Updated_At)
          VALUES ({', '.join('s.' + c for c in every)}, {ts}, {ts})""")
    high = staged.agg(F.max("silver_ts")).first()[0]
    if high is not None:      # moved only after the MERGE succeeded, so a failed run is retried
        append(spark.createDataFrame([(name,)], "fact string")
               .withColumn("watermark", F.lit(high)).withColumn("recorded_at", F.lit(run_ts)),
               path(root, "audit", "watermarks"))
    result = {a: actions.get(a, 0) for a in ("inserted", "updated", "deleted")}
    log("fact_loaded", table=name, rows=read(spark, target).count(), **result)
    return result


def run(spark, root, batch_id, run_ts):
    from .config import SILVER
    s = {t: read(spark, path(root, "silver", t)) for t in SILVER}
    for name, rows in _dimension_rows(s).items():
        load_dimension(spark, root, name, rows, run_ts)
    for name, (_, part, ddl) in FACTS.items():
        create_if_missing(spark, path(root, "gold", name), f"{ddl}, {FACT_AUDIT}", (part,))
    actions = {}
    for name, build in (("fact_production", production_rows), ("fact_sales", sales_rows)):
        rows = build(spark, root, s, _watermark(spark, root, name))
        actions[name] = load_fact(spark, root, name, rows, run_ts)
    return actions
