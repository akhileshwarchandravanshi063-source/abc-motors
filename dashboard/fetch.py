"""Query the ABC Motors Athena views and bake the results into dashboard.html.

Read-only: runs SELECTs in workgroup abc-motors-dev. Usage:
    AWS_PROFILE=abc-motors python fetch.py
"""
import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

import boto3

REGION, DB, WG = "us-east-1", "abc_motors_dev", "abc-motors-dev"
HERE = Path(__file__).parent

QUERIES = {
    "kpi_mfg": "SELECT * FROM v_kpi_manufacturing_total",
    "kpi_sales": "SELECT * FROM v_kpi_sales_total",
    "by_plant": "SELECT * FROM v_manufacturing_by_plant ORDER BY production_volume DESC",
    "by_model": "SELECT * FROM v_manufacturing_by_model ORDER BY production_volume DESC",
    "prod_vs_sales": "SELECT * FROM v_production_vs_sales ORDER BY produced DESC",
    "by_dealer": "SELECT * FROM v_sales_by_dealer ORDER BY net_revenue DESC",
    "sales_by_model": "SELECT * FROM v_sales_by_model ORDER BY net_revenue DESC",
    "by_month": "SELECT * FROM v_sales_by_month ORDER BY year, month",
    "by_day": "SELECT full_date, SUM(production_volume) AS production_volume "
              "FROM v_production_by_day GROUP BY full_date ORDER BY full_date",
    "lead_time": "SELECT * FROM v_lead_time_by_model ORDER BY avg_lead_time_days DESC",
    "defects": "SELECT * FROM v_defects_by_category ORDER BY defects DESC",
    "recon": "SELECT batch_id, check_name, metric, source_value, silver_value, gold_value, status, "
             "checked_at FROM reconciliation ORDER BY checked_at",
    "cdc": "SELECT * FROM cdc_daily ORDER BY load_ts",
    "quarantine": "SELECT error_reason, COUNT(*) AS rows_quarantined FROM quarantine "
                  "GROUP BY error_reason ORDER BY 2 DESC",
}

athena = boto3.client("athena", region_name=REGION)


def run(name_sql):
    name, sql = name_sql
    qid = athena.start_query_execution(
        QueryString=sql, QueryExecutionContext={"Database": DB}, WorkGroup=WG
    )["QueryExecutionId"]
    while True:
        st = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(0.5)
    if st["State"] != "SUCCEEDED":
        return name, {"error": st.get("StateChangeReason", st["State"])}
    rows, cols, token = [], None, None
    while True:
        kw = {"QueryExecutionId": qid, **({"NextToken": token} if token else {})}
        res = athena.get_query_results(**kw)
        meta = res["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]
        data = res["ResultSet"]["Rows"]
        if cols is None:
            cols = [(c["Name"], c["Type"]) for c in meta]
            data = data[1:]  # header row
        for r in data:
            out = {}
            for (cname, ctype), cell in zip(cols, r["Data"]):
                v = cell.get("VarCharValue")
                if v is not None and ctype in ("bigint", "integer", "double", "decimal", "float", "real"):
                    v = float(v) if ("." in v or ctype in ("double", "decimal")) else int(v)
                out[cname] = v
            rows.append(out)
        token = res.get("NextToken")
        if not token:
            return name, rows


with ThreadPoolExecutor(max_workers=6) as pool:
    data = dict(pool.map(run, QUERIES.items()))

errors = {k: v["error"] for k, v in data.items() if isinstance(v, dict) and "error" in v}
for k, e in errors.items():
    print(f"WARN {k}: {e}")

data["_meta"] = {"generated": datetime.now().strftime("%d %b %Y, %H:%M IST"),
                 "source": f"Athena · {DB} · {REGION}"}
(HERE / "data.json").write_text(json.dumps(data, indent=1, default=str))
template = (HERE / "template.html").read_text()
(HERE / "dashboard.html").write_text(
    template.replace("/*__DATA__*/null", json.dumps(data, default=str))
)
print(f"wrote dashboard.html ({len(QUERIES) - len(errors)}/{len(QUERIES)} queries ok)")
