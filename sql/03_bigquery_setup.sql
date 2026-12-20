CREATE SCHEMA IF NOT EXISTS
`ga-4-airflow.orders_analytics`
OPTIONS(location = 'US');


CREATE TABLE IF NOT EXISTS
`ga-4-airflow.orders_analytics.orders` (
    order_id INT64,
    customer_id INT64,
    order_date TIMESTAMP,
    status STRING,
    total_amount NUMERIC,
    completed_at TIMESTAMP,
    shipped_at TIMESTAMP,
    ingestion_timestamp TIMESTAMP,
    last_event_id INT64,
    is_deleted BOOL,
    last_changed_at TIMESTAMP
);


ALTER TABLE `ga-4-airflow.orders_analytics.orders`
ADD COLUMN IF NOT EXISTS last_event_id INT64,
ADD COLUMN IF NOT EXISTS is_deleted BOOL,
ADD COLUMN IF NOT EXISTS last_changed_at TIMESTAMP;


UPDATE `ga-4-airflow.orders_analytics.orders`
SET
    last_event_id = 0,
    is_deleted = FALSE
WHERE last_event_id IS NULL;


CREATE OR REPLACE VIEW
`ga-4-airflow.orders_analytics.active_orders` AS

SELECT *
FROM `ga-4-airflow.orders_analytics.orders`
WHERE is_deleted = FALSE;