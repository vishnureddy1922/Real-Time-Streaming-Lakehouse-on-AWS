-- Register the gold Delta tables in the Glue Data Catalog so Athena can query them.
-- Replace <bucket> with the lakehouse bucket from `terraform output lakehouse_bucket`.

CREATE EXTERNAL TABLE IF NOT EXISTS lakehouse_gold.daily_sales
LOCATION 's3://<bucket>/gold/daily_sales/'
TBLPROPERTIES ('table_type' = 'DELTA');

CREATE EXTERNAL TABLE IF NOT EXISTS lakehouse_gold.daily_funnel
LOCATION 's3://<bucket>/gold/daily_funnel/'
TBLPROPERTIES ('table_type' = 'DELTA');

CREATE EXTERNAL TABLE IF NOT EXISTS lakehouse_gold.dim_customer
LOCATION 's3://<bucket>/gold/dim_customer/'
TBLPROPERTIES ('table_type' = 'DELTA');

-- Example analytics queries ---------------------------------------------------

-- Revenue trend by country, last 7 days
SELECT event_date, country, revenue, orders, avg_order_value
FROM lakehouse_gold.daily_sales
WHERE event_date >= current_date - INTERVAL '7' DAY
ORDER BY event_date DESC, revenue DESC;

-- Funnel health
SELECT event_date, sessions_viewed, cart_rate, conversion_rate
FROM lakehouse_gold.daily_funnel
ORDER BY event_date DESC
LIMIT 14;

-- Customers whose tier changed (SCD2 history)
SELECT customer_id, tier, valid_from, valid_to, is_current
FROM lakehouse_gold.dim_customer
WHERE customer_id IN (
    SELECT customer_id FROM lakehouse_gold.dim_customer GROUP BY customer_id HAVING count(*) > 1
)
ORDER BY customer_id, valid_from;
