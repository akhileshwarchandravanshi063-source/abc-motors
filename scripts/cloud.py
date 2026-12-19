"""Drive the deployed platform.

  python scripts/cloud.py load DAY1 [folder]   upload a batch to S3 and wait for the pipeline
  python scripts/cloud.py publish              register Gold tables and KPI views in Athena
  python scripts/cloud.py report [view ...]    print KPI views, with bytes scanned
  python scripts/cloud.py sql "SELECT ..."     run any query
"""
import json
import subprocess
import sys
import time
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from abc_motors.kpis import views

TABLES = {"gold": ["dim_date", "dim_vehicle", "dim_plant", "dim_dealer", "dim_defect",
                   "fact_production", "fact_sales"],
          "silver": ["quarantine"], "audit": ["reconciliation", "cdc_daily"]}


def outputs():
    raw = subprocess.run(["tofu", f"-chdir={ROOT}/infra", "output", "-json"],
                         check=True, capture_output=True, text=True).stdout
    return {k: v["value"] for k, v in json.loads(raw).items()}


def load(o, batch, folder=None):
    s3, sfn = boto3.client("s3", region_name=o["region"]), boto3.client("stepfunctions", region_name=o["region"])
    for f in sorted(Path(folder or ROOT / "data" / batch).iterdir()):
        if f.is_file() and not f.name.startswith("."):
            s3.upload_file(str(f), o["bucket"], f"landing/{batch}/{f.name}")
            print("uploaded", f.name)
    seen = {e["executionArn"] for e in sfn.list_executions(stateMachineArn=o["state_machine_arn"])["executions"]}
    s3.put_object(Bucket=o["bucket"], Key=f"landing/{batch}/_READY", Body=b"")
    print("marker uploaded; waiting for S3 -> Lambda -> Step Functions")
    t0, arn = time.time(), None
    while time.time() - t0 < 1500:
        time.sleep(5)
        if not arn:
            new = [e for e in sfn.list_executions(stateMachineArn=o["state_machine_arn"])["executions"]
                   if e["executionArn"] not in seen and e["name"].startswith(batch + "-")]
            if new:
                arn = new[0]["executionArn"]
                print("started", new[0]["name"])
            elif time.time() - t0 > 90:
                sys.exit("The pipeline did not start. Check the Lambda log group.")
            continue
        d = sfn.describe_execution(executionArn=arn)
        if d["status"] != "RUNNING":
            print(d["status"], f"after {time.time() - t0:.0f}s", d.get("cause", ""))
            sys.exit(d["status"] != "SUCCEEDED")
    sys.exit("Still running after 25 minutes; check Step Functions.")


def query(o, sql, show=True):
    a = boto3.client("athena", region_name=o["region"])
    q = a.start_query_execution(QueryString=sql, WorkGroup=o["workgroup"],
                                QueryExecutionContext={"Database": o["database"]})["QueryExecutionId"]
    while True:
        e = a.get_query_execution(QueryExecutionId=q)["QueryExecution"]
        if e["Status"]["State"] not in ("QUEUED", "RUNNING"):
            break
        time.sleep(0.5)
    if e["Status"]["State"] != "SUCCEEDED":
        raise RuntimeError(f"{e['Status'].get('StateChangeReason')}\n{sql}")
    if show:
        rows = [[c.get("VarCharValue", "NULL") for c in r["Data"]]
                for r in a.get_query_results(QueryExecutionId=q)["ResultSet"]["Rows"]]
        widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))] if rows else []
        for r in rows:
            print("  ".join(c.ljust(w) for c, w in zip(r, widths)))
        print(f"[{e['Statistics'].get('DataScannedInBytes', 0):,} bytes scanned]\n")


def publish(o):
    for layer, tables in TABLES.items():
        for t in tables:
            query(o, f"CREATE EXTERNAL TABLE IF NOT EXISTS {t} LOCATION "
                     f"'s3://{o['bucket']}/{layer}/{t}/' TBLPROPERTIES ('table_type'='DELTA')", False)
            print("table", t)
    for name, sql in views("athena").items():
        query(o, f"CREATE OR REPLACE VIEW {name} AS\n{sql}", False)
        print("view ", name)


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in ("load", "publish", "report", "sql"):
        sys.exit(__doc__)
    cmd, args, out = sys.argv[1], sys.argv[2:], outputs()
    if cmd == "load":
        load(out, *args)
    elif cmd == "publish":
        publish(out)
    elif cmd == "sql":
        query(out, args[0])
    else:
        for view in args or views("athena"):
            print("==", view)
            query(out, f"SELECT * FROM {view}")
