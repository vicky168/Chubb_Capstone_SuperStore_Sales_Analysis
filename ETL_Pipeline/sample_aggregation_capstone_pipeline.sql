-- ============================================================
-- SUPERSTORE DLT PIPELINE (RENAMED TABLES – NO CONFLICT)
-- SOURCE → BRONZE → SILVER → GOLD
-- ============================================================

-- =======================
-- BRONZE LAYER
-- =======================
CREATE OR REFRESH LIVE TABLE superstore_bronze_dlt
COMMENT "DLT Bronze layer: Staging data from superstore_cleaned"
AS
SELECT *
FROM workspace.default.superstore_cleaned;

-- =======================
-- SILVER LAYER
-- =======================
CREATE OR REFRESH LIVE TABLE superstore_silver_dlt
COMMENT "DLT Silver layer: Cleaned and transformed SuperStore data"
AS
SELECT
    order_id,
    TO_DATE(order_date) AS order_date,
    region,
    category,
    sub_category,
    CAST(sales AS DOUBLE) AS sales,
    CAST(profit AS DOUBLE) AS profit,
    CAST(discount AS DOUBLE) AS discount,
    CAST(quantity AS INT) AS quantity,

    -- Feature engineering
    CASE
        WHEN sales > 0 THEN profit / sales
        ELSE 0
    END AS profit_margin,

    YEAR(TO_DATE(order_date)) AS order_year,
    MONTH(TO_DATE(order_date)) AS order_month

FROM LIVE.superstore_bronze_dlt
WHERE
    order_date IS NOT NULL
    AND sales IS NOT NULL
    AND sales >= 0;

-- =======================
-- GOLD LAYER – KPI TABLES
-- =======================

-- 1️⃣ Overall Sales Summary
CREATE OR REFRESH LIVE TABLE gold_sales_summary_dlt
COMMENT "DLT Gold: Overall sales and profit KPIs"
AS
SELECT
    SUM(sales) AS total_sales,
    SUM(profit) AS total_profit,
    AVG(profit_margin) AS avg_profit_margin
FROM LIVE.superstore_silver_dlt;

-- 2️⃣ Category Performance
CREATE OR REFRESH LIVE TABLE gold_category_performance_dlt
COMMENT "DLT Gold: Category-wise performance"
AS
SELECT
    category,
    SUM(sales) AS total_sales,
    SUM(profit) AS total_profit,
    AVG(profit_margin) AS avg_profit_margin
FROM LIVE.superstore_silver_dlt
GROUP BY category;

-- 3️⃣ Region Performance
CREATE OR REFRESH LIVE TABLE gold_region_performance_dlt
COMMENT "DLT Gold: Region-wise performance"
AS
SELECT
    region,
    SUM(sales) AS total_sales,
    SUM(profit) AS total_profit
FROM LIVE.superstore_silver_dlt
GROUP BY region;

-- 4️⃣ Monthly Trends
CREATE OR REFRESH LIVE TABLE gold_monthly_trends_dlt
COMMENT "DLT Gold: Monthly sales and profit trends"
AS
SELECT
    order_year,
    order_month,
    SUM(sales) AS monthly_sales,
    SUM(profit) AS monthly_profit
FROM LIVE.superstore_silver_dlt
GROUP BY order_year, order_month;

-- 5️⃣ Loss-Making Sub-Categories
CREATE OR REFRESH LIVE TABLE gold_loss_products_dlt
COMMENT "DLT Gold: Loss-making sub-categories"
AS
SELECT
    sub_category,
    SUM(sales) AS total_sales,
    SUM(profit) AS total_loss
FROM LIVE.superstore_silver_dlt
WHERE profit < 0
GROUP BY sub_category;
