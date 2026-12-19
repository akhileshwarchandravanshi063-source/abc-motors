# Ready-to-run Athena queries (for live questions)

Use these when judges ask for a slice of the data we didn't put on the dashboard.

**Where:** AWS console → Athena → Query editor. Region **us-east-1**, workgroup **abc-motors-dev**,
database **abc_motors_dev**. Paste a query and press **Run**. Each finishes in about 1–2 seconds.

All of them were tested on the live data after Days 1–3.

---

## 1. "Show us Chennai": everything at a glance

Chennai has a plant (Chennai Assembly) and a dealer (Metro Auto Chennai).

```sql
SELECT 'Production (Chennai plant)' AS area, p.plant_name AS name,
       SUM(f.units_produced) AS vehicles, ROUND(AVG(f.actual_hours), 1) AS avg_build_hours,
       NULL AS net_revenue_inr
FROM fact_production f JOIN dim_plant p ON f.plant_key = p.plant_key
WHERE p.city = 'Chennai'
GROUP BY p.plant_name
UNION ALL
SELECT 'Sales (Chennai dealers)', dl.dealer_name, SUM(s.units_sold), NULL, SUM(s.net_sales_amount)
FROM fact_sales s JOIN dim_dealer dl ON s.dealer_key = dl.dealer_key
WHERE dl.city = 'Chennai'
GROUP BY dl.dealer_name;
```
Expected: Chennai Assembly built **9** vehicles (avg 17.8 h); Metro Auto Chennai sold **6** for **₹85.5 lakh**.

## 2. Chennai plant, every vehicle

```sql
SELECT d.full_date, f.production_order_id, v.vin, v.model_name,
       f.actual_hours, f.defect_count, f.first_pass_flag
FROM fact_production f
JOIN dim_plant p   ON f.plant_key   = p.plant_key
JOIN dim_date d    ON f.date_key    = d.date_key
JOIN dim_vehicle v ON f.vehicle_key = v.vehicle_key
WHERE p.city = 'Chennai'
ORDER BY d.full_date;
```
Empty `defect_count` means *not inspected*, which is different from zero defects.

## 3. Chennai dealer, every sale

```sql
SELECT d.full_date, s.invoice_id, v.vin, v.model_name,
       s.gross_amount, s.discount_amount, s.net_sales_amount
FROM fact_sales s
JOIN dim_dealer dl ON s.dealer_key  = dl.dealer_key
JOIN dim_date d    ON s.date_key    = d.date_key
JOIN dim_vehicle v ON s.vehicle_key = v.vehicle_key
WHERE dl.city = 'Chennai'
ORDER BY d.full_date;
```

**Any other city:** in queries 1–3, change `'Chennai'` to `'Pune'` or `'New Delhi'`.

## 4. Every city, production and sales side by side

```sql
SELECT city, SUM(produced) AS produced, SUM(sold) AS sold, SUM(net_revenue) AS net_revenue_inr
FROM (
  SELECT p.city, f.units_produced AS produced, 0 AS sold, 0 AS net_revenue
  FROM fact_production f JOIN dim_plant p ON f.plant_key = p.plant_key
  UNION ALL
  SELECT dl.city, 0, s.units_sold, s.net_sales_amount
  FROM fact_sales s JOIN dim_dealer dl ON s.dealer_key = dl.dealer_key
)
GROUP BY city
ORDER BY city;
```
Expected: Chennai 9 built / 6 sold, New Delhi 0 / 4, Pune 10 / 5. Totals are **19 / 15**.

## 5. "Show the data by day": production and sales per calendar day

```sql
WITH p AS (
  SELECT d.full_date, SUM(f.units_produced) AS produced
  FROM fact_production f JOIN dim_date d ON f.date_key = d.date_key
  GROUP BY d.full_date),
s AS (
  SELECT d.full_date, SUM(x.units_sold) AS sold, SUM(x.net_sales_amount) AS net_revenue
  FROM fact_sales x JOIN dim_date d ON x.date_key = d.date_key
  GROUP BY d.full_date)
SELECT COALESCE(p.full_date, s.full_date) AS day,
       COALESCE(produced, 0) AS produced, COALESCE(sold, 0) AS sold,
       COALESCE(net_revenue, 0) AS net_revenue_inr
FROM p FULL OUTER JOIN s ON p.full_date = s.full_date
ORDER BY day;
```

## 6. "Show it by load day": what each batch (DAY1 / DAY2 / DAY3) changed

```sql
SELECT batch_id, source, source_inserts, source_updates, source_deletes,
       gold_inserted, gold_updated, gold_deleted, load_ts
FROM cdc_daily
ORDER BY load_ts, source;
```
The last two rows are the **Day 2 replay**: the source sent its changes again, and Gold changed **0 / 0 / 0**.

## 7. One date range

```sql
SELECT d.full_date, p.plant_name, v.model_name, f.units_produced
FROM fact_production f
JOIN dim_date d    ON f.date_key    = d.date_key
JOIN dim_plant p   ON f.plant_key   = p.plant_key
JOIN dim_vehicle v ON f.vehicle_key = v.vehicle_key
WHERE d.full_date BETWEEN DATE '2026-10-10' AND DATE '2026-10-15'
ORDER BY d.full_date;
```

---

## Ready-made KPI views (one line each)

```sql
SELECT * FROM v_kpi_sales_total;          -- 15 sold, net revenue, avg price, discount rate
SELECT * FROM v_kpi_manufacturing_total;  -- 19 built, build hours, first-pass yield, defects per 100
SELECT * FROM v_manufacturing_by_plant;   -- plant scorecard
SELECT * FROM v_sales_by_dealer;          -- dealer scorecard (with region)
SELECT * FROM v_production_vs_sales;      -- built vs sold vs unsold, by model
SELECT * FROM v_lead_time_by_vin;         -- days from production to sale, per car
SELECT * FROM v_sales_by_month;           -- monthly sales
SELECT * FROM reconciliation WHERE status <> 'PASS';  -- returns no rows: every check passed
```

**Tip:** in the Athena results, use **Download results** to give judges a CSV of any answer.
