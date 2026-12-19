"""Loads sql/kpis.sql and renders it for Spark (tests) or Athena (AWS)."""
import re
from pathlib import Path

# CAST to DOUBLE matters: Athena would otherwise round integer division down.
MFG = """SUM(f.Units_Produced) AS production_volume,
  CAST(SUM(CASE WHEN f.Units_Produced > 0 THEN f.Actual_Hours END) AS DOUBLE) / NULLIF(SUM(f.Units_Produced), 0) AS avg_manufacturing_hours,
  COUNT(DISTINCT CASE WHEN f.First_Pass_Flag IS NOT NULL THEN f.Vehicle_Key END) AS inspected_vins,
  100 * CAST(SUM(f.First_Pass_Flag) AS DOUBLE) / NULLIF(COUNT(DISTINCT CASE WHEN f.First_Pass_Flag IS NOT NULL THEN f.Vehicle_Key END), 0) AS first_pass_yield_pct,
  100 * CAST(SUM(f.Defect_Count) AS DOUBLE) / NULLIF(SUM(f.Units_Produced), 0) AS defects_per_100_vehicles,
  CAST(SUM(f.Rework_Hours) AS DOUBLE) / NULLIF(SUM(f.Units_Produced), 0) AS rework_hours_per_vehicle"""
SALES = """SUM(s.Units_Sold) AS vehicles_sold,
  SUM(s.Net_Sales_Amount) AS net_revenue,
  CAST(SUM(CASE WHEN s.Units_Sold > 0 THEN s.Net_Sales_Amount END) AS DOUBLE) / NULLIF(SUM(CASE WHEN s.Units_Sold > 0 THEN s.Units_Sold END), 0) AS avg_selling_price,
  100 * CAST(SUM(s.Discount_Amount) AS DOUBLE) / NULLIF(CAST(SUM(s.Gross_Amount) AS DOUBLE), 0) AS discount_rate_pct"""


def views(dialect):
    text = (Path(__file__).resolve().parents[1] / "sql" / "kpis.sql").read_text()
    days = r"date_diff('day', \1, \2)" if dialect == "athena" else r"datediff(\2, \1)"
    out = {}
    for block in text.split("-- name: ")[1:]:
        name, sql = block.split("\n", 1)
        sql = sql.replace("{MFG}", MFG).replace("{SALES}", SALES)
        out[name.strip()] = re.sub(r"\{DAYS\(([^,]+),([^)]+)\)\}", days, sql).strip()
    return out
