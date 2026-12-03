-- Run in Databricks SQL after the batch pipeline has created the Delta paths.
-- Replace <bucket> with the bucket used for RETAIL_LAKEHOUSE_BASE_PATH.

CREATE SCHEMA IF NOT EXISTS main.retail_lakehouse;

CREATE TABLE IF NOT EXISTS main.retail_lakehouse.gold_daily_sales
USING DELTA
LOCATION 's3://<bucket>/retail_lakehouse/gold/daily_sales';

-- Daily sales trends
SELECT sale_date, SUM(gross_sales) AS gross_sales, SUM(total_units) AS units_sold,
       SUM(transaction_count) AS transaction_count
FROM main.retail_lakehouse.gold_daily_sales
GROUP BY sale_date
ORDER BY sale_date DESC;

-- Top-selling products by revenue
SELECT product_id, SUM(gross_sales) AS gross_sales, SUM(total_units) AS units_sold
FROM main.retail_lakehouse.gold_daily_sales
GROUP BY product_id
ORDER BY gross_sales DESC
LIMIT 20;

-- Store performance
SELECT store_id, SUM(gross_sales) AS gross_sales, SUM(transaction_count) AS transactions
FROM main.retail_lakehouse.gold_daily_sales
GROUP BY store_id
ORDER BY gross_sales DESC;
