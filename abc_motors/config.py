"""What each source file looks like, and the schema of every Silver table."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Source:
    pattern: str          # regex matched against the file name
    required: tuple       # a file missing any of these columns is rejected as a whole


SOURCES = {
    "vehicle_master": Source(r"^vehicle_master.*\.csv$",
        ("vin", "model_code", "variant", "engine_type", "fuel_type", "model_year")),
    "plant_master": Source(r"^plant_master.*\.csv$",
        ("plant_code", "plant_name", "city", "state", "country", "daily_capacity_units")),
    "dealer_master": Source(r"^dealer_master.*\.csv$",
        ("dealer_code", "dealer_name", "region", "city", "state")),
    "model_catalog": Source(r"^model_catalog.*\.csv$",
        ("model_code", "model_name", "body_type")),
    "calendar": Source(r"^calendar.*\.csv$",
        ("date_key", "full_date", "day", "month", "quarter", "year", "week")),
    # Day 1 snapshot from the plant database
    "production_orders": Source(r"^production_orders_cdc.*\.csv$",
        ("production_order_id", "vin", "plant_code", "actual_start", "actual_completion",
         "status", "units_produced", "actual_hours")),
    "dealer_sales": Source(r"^dealer_sales.*\.csv$",
        ("invoice_id", "invoice_line_no", "vin", "dealer_code", "invoice_date", "quantity",
         "gross_sales_amount", "discount_amount", "net_sales_amount", "currency")),
    # Day 2+ CDC extracts: different columns from the Day 1 files
    "production_changes": Source(r"^fact_production_.*\.csv$",
        ("change_timestamp", "operation", "production_order_id", "vin", "plant_code",
         "completion_date", "units_produced", "actual_hours", "rework_hours", "defect_count",
         "primary_defect_code", "first_pass_flag")),
    "sales_changes": Source(r"^fact_sales_.*\.csv$",
        ("change_timestamp", "operation", "invoice_id", "invoice_line_no", "vin", "dealer_code",
         "invoice_date", "units_sold", "gross_amount", "discount_amount", "net_sales_amount",
         "currency")),
    # In the brief, but not in the files we were given. Loaded if it ever arrives.
    "quality_inspections": Source(r"^quality_inspection.*\.json$",
        ("inspection_id", "vin", "production_order_id", "defect_count", "inspection_outcome",
         "rework_hours")),
}

REPORTING_CURRENCY = "INR"   # no FX table was supplied, so other currencies are quarantined
ORDER_STATUSES = ("Planned", "In Progress", "Completed", "Cancelled")

# Snapshot files carry no change time. This baseline makes any CDC change newer than them.
BASELINE_TS = "1970-01-01 00:00:00"

# Columns every Silver table carries for CDC ordering and audit.
AUDIT_DDL = ("is_deleted boolean, change_ts timestamp, row_hash string, batch_id string, "
             "source_system string, created_at timestamp, updated_at timestamp")

SILVER = {   # table: (business key, columns)
    "vehicles": (("vin",),
        "vin string, model_code string, variant string, engine_type string, fuel_type string, "
        "model_year int"),
    "plants": (("plant_code",),
        "plant_code string, plant_name string, city string, state string, country string, "
        "capacity int"),
    "dealers": (("dealer_code",),
        "dealer_code string, dealer_name string, region string, city string, state string"),
    "models": (("model_code",),
        "model_code string, model_name string, body_type string"),
    "calendar": (("full_date",),
        "full_date date, date_key int, day int, month int, quarter int, year int, week int"),
    "production_orders": (("production_order_id", "vin"),
        "production_order_id string, vin string, plant_code string, planned_start timestamp, "
        "planned_completion timestamp, actual_start timestamp, actual_completion timestamp, "
        "completion_date date, status string, units_produced int, standard_hours decimal(10,2), "
        "actual_hours decimal(10,2), rework_hours decimal(10,2), defect_count int, "
        "primary_defect_code string, first_pass_flag int"),
    "sales": (("invoice_id", "invoice_line_no"),
        "invoice_id string, invoice_line_no int, vin string, dealer_code string, "
        "invoice_date date, units_sold int, gross_amount decimal(18,2), "
        "discount_amount decimal(18,2), net_sales_amount decimal(18,2), currency string, "
        "sale_type string"),
    "quality_inspections": (("inspection_id",),
        "inspection_id string, vin string, production_order_id string, inspection_ts timestamp, "
        "defect_count int, inspection_outcome string, rework_hours decimal(10,2), "
        "defect_code string"),
}
