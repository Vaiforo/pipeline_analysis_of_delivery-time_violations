CREATE TABLE
    if NOT EXISTS dwh.fact_orders (
        order_id String,
        customer_id String,
        order_status String,
        customer_state String,
        order_purchase_timestamp DateTime,
        order_date Date MATERIALIZED toDate (order_purchase_timestamp),
        order_approved_at Nullable (DateTime),
        order_delivered_carrier_date Nullable (DateTime),
        order_delivered_customer_date Nullable (DateTime),
        order_estimated_delivery_date Nullable (DateTime),
        reject_reason Nullable (String)
    ) ENGINE = MergeTree
PARTITION BY
    toYYYYMM (order_date)
ORDER BY
    (order_date, order_id);

CREATE TABLE
    IF NOT EXISTS dwh.fact_orders_stage AS dwh.fact_orders ENGINE = MergeTree
PARTITION BY
    toYYYYMM (order_date)
ORDER BY
    (order_date, order_id);