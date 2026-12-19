"""Bad and late data. These few rows exist only in this test, never in the demo data."""
import json

import pytest
from conftest import land

from abc_motors import reconcile
from abc_motors.common import read
from abc_motors.main import run_batch

V = "TESTVIN000000000"          # 16 characters; add one more for a valid VIN
PROD = ("production_order_id,vin,plant_code,planned_start,planned_completion,actual_start,"
        "actual_completion,status,units_produced,standard_hours,actual_hours\n")
SALE = ("invoice_id,invoice_line_no,vin,dealer_code,invoice_date,quantity,gross_sales_amount,"
        "discount_amount,net_sales_amount,currency\n")


def order(no, vin, hours="12", done="2026-10-02T10:00:00", status="Completed"):
    return f"{no},{vin},PL09,,,2026-10-01T10:00:00,{done},{status},1,16,{hours}\n"


@pytest.fixture(scope="module")
def world(spark, tmp_path_factory):
    src, root = tmp_path_factory.mktemp("src"), str(tmp_path_factory.mktemp("lake"))
    (src / "production_orders_cdc.csv").write_text(PROD
        + order("A1", f" {V.lower()}1 ")            # fixed: spaces and lower case
        + order("A2", f"{V}2") + order("A2", f"{V}2")   # exact duplicate
        + order("A3", V)                            # 16 characters
        + order("A4", f"{V}4", hours="-5")
        + order("A5", f"{V}5", done="2026-09-30T10:00:00")
        + order("A6", f"{V}6", hours="abc")
        + order("A7", "") + order("A8", f"{V}8"))
    (src / "dealer_sales.csv").write_text(SALE
        + f"S1,1,{V}1,DL77,2026-10-05,1,1000,100,900,INR\n"
        + f"S1,2,{V}2,DL77,2026-10-05,1,1000,0,1000,inr\n"
        + f"S2,1,{V}2,DL77,2026-10-09,-1,-1000,0,-1000,INR\n"      # a return
        + f"S3,1,{V}1,DL77,2026-10-05,1,1000,1500,-500,INR\n"      # discount above gross
        + f"S4,1,{V}1,DL77,2026-10-05,1,1000,100,950,INR\n"        # wrong net
        + f"S5,1,{V}1,DL77,2026-10-05,1,1000,0,1000,USD\n"
        + f"S6,1,{V}1,DL77,2026-13-45,1,1000,0,1000,INR\n")
    (src / "plant_master.csv").write_text("wrong,header\n1,2\n")    # malformed file
    (src / "quality_inspections.json").write_text(json.dumps([
        {"inspection_id": "Q1", "vin": f"{V}1", "production_order_id": "A1", "defect_count": 2,
         "inspection_outcome": "rework", "rework_hours": 3, "defect_code": "PAINT"},
        {"inspection_id": "Q2", "vin": f"{V}1", "production_order_id": "A1", "defect_count": 0,
         "inspection_outcome": "Pass", "rework_hours": 0},
        {"inspection_id": "Q3", "vin": f"{V}2", "production_order_id": "A2", "defect_count": 0,
         "inspection_outcome": "PASS", "rework_hours": 0}]))
    land(root, "B1", *src.iterdir())
    run_batch(spark, root, "B1")
    first = {r.Dealer_Code: r for r in read(spark, f"{root}/gold/dim_dealer").collect()}
    late = tmp_path_factory.mktemp("late") / "dealer_master.csv"
    late.write_text("dealer_code,dealer_name,region,city,state\nDL77,Late Motors,East,Kolkata,West Bengal\n")
    land(root, "B2", late)
    run_batch(spark, root, "B2")
    return root, first


def test_bad_rows_are_quarantined_with_a_reason(spark, world):
    q = {(r.source_system, r.record_identifier.split("|")[0]): r.error_reason
         for r in read(spark, f"{world[0]}/silver/quarantine").collect()}
    p, s = "production_orders", "dealer_sales"
    assert q[(p, "A2")] == "DUPLICATE_RECORD"
    assert q[(p, "A3")] == "INVALID_VIN" and q[(p, "A7")] == "INVALID_VIN"
    assert q[(p, "A4")] == "NEGATIVE_HOURS"
    assert q[(p, "A5")] == "COMPLETION_BEFORE_START"
    assert q[(p, "A6")] == "UNPARSEABLE_DATE_OR_NUMBER"
    assert q[(s, "S3")] == "INVALID_DISCOUNT"
    assert q[(s, "S4")] == "NET_NOT_EQUAL_GROSS_MINUS_DISCOUNT"
    assert q[(s, "S5")] == "UNSUPPORTED_CURRENCY"
    assert q[(s, "S6")] == "MISSING_INVOICE_DATE"
    assert q[("plant_master", "plant_master.csv")].startswith("FILE_REJECTED")
    assert len(q) == 11


def test_two_inspections_do_not_duplicate_production(spark, world):
    rows = {r.Production_Order_ID: r for r in read(spark, f"{world[0]}/gold/fact_production").collect()}
    assert set(rows) == {"A1", "A2", "A8"}
    a1, a2, a8 = rows["A1"], rows["A2"], rows["A8"]
    assert (a1.Units_Produced, float(a1.Actual_Hours)) == (1, 12.0)
    assert (a1.Defect_Count, float(a1.Rework_Hours), a1.First_Pass_Flag) == (2, 3.0, 0)
    assert (a2.Defect_Count, a2.First_Pass_Flag, a2.Defect_Key) == (0, 1, 0)      # No Defect
    assert (a8.Defect_Count, a8.First_Pass_Flag, a8.Defect_Key) == (None, None, -1)  # not inspected


def test_return_is_negative(spark, world):
    s = read(spark, f"{world[0]}/gold/fact_sales")
    assert s.count() == 3 and s.agg({"Units_Sold": "sum"}).first()[0] == 1
    assert s.where("Sale_Type = 'RETURN'").first().Units_Sold == -1


def test_late_dealer_fills_in_its_placeholder(spark, world):
    root, first = world
    now = {r.Dealer_Code: r for r in read(spark, f"{root}/gold/dim_dealer").collect()}
    assert first["DL77"].Is_Inferred and first["DL77"].Region is None
    assert (now["DL77"].Region, now["DL77"].Is_Inferred) == ("East", False)
    assert now["DL77"].Dealer_Key == first["DL77"].Dealer_Key     # so facts need no rewrite


def test_reconciliation_catches_a_missing_gold_row(spark, world):
    root = world[0]
    assert all(a == b == c for _, _, a, b, c in reconcile.production(spark, root))
    spark.sql(f"DELETE FROM delta.`{root}/gold/fact_production` WHERE Production_Order_ID = 'A8'")
    _, _, source, silver, gold = reconcile.production(spark, root)[0]
    assert (source, silver, gold) == (3, 3, 2)
