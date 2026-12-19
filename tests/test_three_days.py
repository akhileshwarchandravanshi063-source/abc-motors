"""The supplied Day 1-3 files, checked against the READMEs and against hand-worked KPIs."""
from decimal import Decimal

import pytest
from conftest import land_day

from abc_motors.common import read
from abc_motors.kpis import views
from abc_motors.main import run_batch


def snapshot(spark, root):
    return {t: sorted(map(tuple, read(spark, f"{root}/gold/{t}").drop("Created_At", "Updated_At").collect()),
                      key=str) for t in ("fact_production", "fact_sales", "dim_vehicle", "dim_defect")}


@pytest.fixture(scope="module")
def world(spark, tmp_path_factory):
    root, out = str(tmp_path_factory.mktemp("lake")), {}
    for n in (1, 2, 3):
        land_day(root, n)
        result = run_batch(spark, root, f"DAY{n}")
        snap = snapshot(spark, root)
        out[n] = (result["actions"], len(snap["fact_production"]), len(snap["fact_sales"]))
    out["before"] = snap
    out["replay"] = run_batch(spark, root, "DAY2")["actions"]     # an OLD batch, after Day 3
    out["after"] = snapshot(spark, root)
    for t in ("dim_date", "dim_vehicle", "dim_plant", "dim_dealer", "dim_defect", "fact_production", "fact_sales"):
        read(spark, f"{root}/gold/{t}").createOrReplaceTempView(t)
    for name, sql in views("spark").items():
        spark.sql(f"CREATE OR REPLACE TEMP VIEW {name} AS {sql}")
    out["root"] = root
    return out


def test_day1_loads_only_completed_orders(world):
    assert world[1][1:] == (18, 13)


def test_day2_matches_readme(world):
    assert world[2] == ({"fact_production": {"inserted": 2, "updated": 1, "deleted": 0},
                         "fact_sales": {"inserted": 2, "updated": 1, "deleted": 1}}, 20, 14)


def test_day3_matches_readme_operations(world):
    # The README states 14 sales rows, but 14 + 2 inserts - 1 delete is 15.
    assert world[3] == ({"fact_production": {"inserted": 0, "updated": 2, "deleted": 1},
                         "fact_sales": {"inserted": 2, "updated": 1, "deleted": 1}}, 19, 15)


def test_rerun_is_idempotent_and_old_batch_cannot_undo_newer_one(world):
    assert all(n == 0 for a in world["replay"].values() for n in a.values())
    assert world["before"] == world["after"]


def test_update_keeps_columns_missing_from_the_change_file(spark, world):
    r = read(spark, f"{world['root']}/silver/production_orders").where("production_order_id = 'PO00006'").first()
    assert r.planned_start is not None and r.actual_hours == Decimal("19.40")


def test_deleted_rows_stay_in_silver_for_audit(spark, world):
    gone = read(spark, f"{world['root']}/silver/sales").where("is_deleted").select("invoice_id").collect()
    assert {r[0] for r in gone} == {"INV00008", "INV00010"}


def test_manufacturing_kpis_by_hand(spark, world):
    k = spark.table("v_kpi_manufacturing_total").first()
    # Inspected: PO06 (1 defect), PO12 (2), PO19 (0, first pass), PO20 (2)
    assert (k.production_volume, k.inspected_vins) == (19, 4)
    assert k.first_pass_yield_pct == pytest.approx(25.0)
    assert k.defects_per_100_vehicles == pytest.approx(100 * 5 / 19)
    assert k.rework_hours_per_vehicle == pytest.approx(7.5 / 19)
    assert k.avg_manufacturing_hours == pytest.approx(325.4 / 19)


def test_sales_kpis_by_hand(spark, world):
    k = spark.table("v_kpi_sales_total").first()
    assert (k.vehicles_sold, k.net_revenue) == (15, Decimal("22059000.00"))
    assert k.avg_selling_price == pytest.approx(22059000 / 15)
    assert k.discount_rate_pct == pytest.approx(100 * 691000 / 22750000)


def test_lead_time_and_every_view_runs(spark, world):
    lead = {r.VIN[-2:]: r.lead_time_days for r in spark.table("v_lead_time_by_vin").collect()}
    assert len(lead) == 15 and lead["01"] == 6 and lead["17"] == 17     # 3->9 Oct, 19 Oct->5 Nov
    for name in views("spark"):
        assert spark.table(name).count() > 0, name
    assert spark.table("v_production_vs_sales").agg({"unsold": "sum"}).first()[0] == 19 - 15


def test_gold_has_exactly_five_dimensions_and_two_facts(world):
    import os
    names = sorted(os.listdir(f"{world['root']}/gold"))
    assert names == ["dim_date", "dim_dealer", "dim_defect", "dim_plant", "dim_vehicle",
                     "fact_production", "fact_sales"]
