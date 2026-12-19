-- KPI views over Gold. Formulas follow the ABC Motors brief.
-- {DAYS(a,b)} = whole days from a to b; it is written differently in Spark and in Athena.
-- {MFG} and {SALES} hold the shared KPI formulas, so each one is defined exactly once.

-- name: v_kpi_manufacturing_total
SELECT {MFG} FROM fact_production f

-- name: v_kpi_sales_total
SELECT {SALES} FROM fact_sales s

-- name: v_manufacturing_by_plant
SELECT p.Plant_Code, p.Plant_Name, {MFG}
FROM fact_production f JOIN dim_plant p ON f.Plant_Key = p.Plant_Key
GROUP BY p.Plant_Code, p.Plant_Name

-- name: v_manufacturing_by_model
SELECT v.Model_Code, v.Model_Name, {MFG}
FROM fact_production f JOIN dim_vehicle v ON f.Vehicle_Key = v.Vehicle_Key
GROUP BY v.Model_Code, v.Model_Name

-- name: v_production_by_day
SELECT d.Full_Date, p.Plant_Code, v.Model_Code, SUM(f.Units_Produced) AS production_volume
FROM fact_production f
JOIN dim_date d ON f.Date_Key = d.Date_Key
JOIN dim_plant p ON f.Plant_Key = p.Plant_Key
JOIN dim_vehicle v ON f.Vehicle_Key = v.Vehicle_Key
GROUP BY d.Full_Date, p.Plant_Code, v.Model_Code

-- name: v_defects_by_category
SELECT q.Defect_Code, q.Defect_Category, COUNT(*) AS orders, SUM(f.Defect_Count) AS defects,
       SUM(f.Rework_Hours) AS rework_hours
FROM fact_production f JOIN dim_defect q ON f.Defect_Key = q.Defect_Key
GROUP BY q.Defect_Code, q.Defect_Category

-- name: v_sales_by_dealer
SELECT d.Region, d.Dealer_Code, d.Dealer_Name, {SALES}
FROM fact_sales s JOIN dim_dealer d ON s.Dealer_Key = d.Dealer_Key
GROUP BY d.Region, d.Dealer_Code, d.Dealer_Name

-- name: v_sales_by_model
SELECT v.Model_Code, v.Model_Name, {SALES}
FROM fact_sales s JOIN dim_vehicle v ON s.Vehicle_Key = v.Vehicle_Key
GROUP BY v.Model_Code, v.Model_Name

-- name: v_sales_by_month
SELECT d.Year, d.Month, {SALES}
FROM fact_sales s JOIN dim_date d ON s.Date_Key = d.Date_Key
GROUP BY d.Year, d.Month

-- name: v_lead_time_by_vin
WITH made AS (
  SELECT f.Vehicle_Key, MAX(d.Full_Date) AS completed_on
  FROM fact_production f JOIN dim_date d ON f.Date_Key = d.Date_Key GROUP BY f.Vehicle_Key
), sold AS (
  -- One row per car: its latest sale, and only while it has not been returned.
  SELECT s.Vehicle_Key, MAX(CASE WHEN s.Units_Sold > 0 THEN d.Full_Date END) AS sold_on
  FROM fact_sales s JOIN dim_date d ON s.Date_Key = d.Date_Key
  WHERE s.Vehicle_Key <> -1 GROUP BY s.Vehicle_Key HAVING SUM(s.Units_Sold) > 0
)
SELECT v.VIN, v.Model_Code, made.completed_on, sold.sold_on,
       {DAYS(made.completed_on,sold.sold_on)} AS lead_time_days
FROM made JOIN sold ON made.Vehicle_Key = sold.Vehicle_Key
JOIN dim_vehicle v ON v.Vehicle_Key = made.Vehicle_Key

-- name: v_lead_time_by_model
SELECT Model_Code, COUNT(*) AS cars, AVG(CAST(lead_time_days AS DOUBLE)) AS avg_lead_time_days,
       MAX(lead_time_days) AS longest_days
FROM v_lead_time_by_vin GROUP BY Model_Code

-- name: v_production_vs_sales
WITH made AS (SELECT Vehicle_Key, SUM(Units_Produced) AS n FROM fact_production GROUP BY Vehicle_Key),
     sold AS (SELECT Vehicle_Key, SUM(Units_Sold) AS n FROM fact_sales GROUP BY Vehicle_Key)
SELECT v.Model_Code, v.Model_Name, COALESCE(SUM(made.n), 0) AS produced,
       COALESCE(SUM(sold.n), 0) AS sold,
       COALESCE(SUM(made.n), 0) - COALESCE(SUM(sold.n), 0) AS unsold
FROM dim_vehicle v LEFT JOIN made ON made.Vehicle_Key = v.Vehicle_Key
LEFT JOIN sold ON sold.Vehicle_Key = v.Vehicle_Key
WHERE v.Vehicle_Key <> -1 GROUP BY v.Model_Code, v.Model_Name
