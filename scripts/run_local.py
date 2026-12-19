"""Development only: run the same pipeline on this laptop. python scripts/run_local.py OUT DAY1 DAY2"""
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from abc_motors.common import get_spark
from abc_motors.main import run_batch

out, batches = Path(sys.argv[1]).resolve(), sys.argv[2:]
spark = get_spark(local=True)
for b in batches:
    shutil.copytree(ROOT / "data" / b, out / "landing" / b, dirs_exist_ok=True)
    run_batch(spark, str(out), b)
for t in ("fact_production", "fact_sales", "dim_defect", "dim_dealer"):
    print(t)
    spark.read.format("delta").load(f"{out}/gold/{t}").drop("Row_Hash", "Created_At", "Updated_At").show(30, False)
