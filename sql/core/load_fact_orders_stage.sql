ALTER TABLE dwh.fact_orders_stage
DROP PARTITION 201805;

INSERT INTO
    dwh.fact_orders_stage (
        order_id,
        customer_id,
        order_status,
        customer_state,
        order_purchase_timestamp,
        order_approved_at,
        order_delivered_carrier_date,
        order_delivered_customer_date,
        order_estimated_delivery_date,
        reject_reason
    )
SELECT
    order_id,
    customer_id,
    order_status,
    customer_state,
    toDateTime (order_purchase_timestamp),
    toDateTimeOrNull (order_approved_at),
    toDateTimeOrNull (order_delivered_carrier_date),
    toDateTimeOrNull (order_delivered_customer_date),
    toDateTimeOrNull (order_estimated_delivery_date),
    reject_reason
FROM
    file (
        'spark/2018-05/clear-orders/part-*.parquet',
        'Parquet'
    );

SELECT
    count() AS rows,
    uniqExact (order_id) AS unique_orders
FROM
    dwh.fact_orders_stage
WHERE
    toYYYYMM (order_date) = 201805;

ALTER TABLE dwh.fact_orders REPLACE PARTITION 201805
FROM
    dwh.fact_orders_stage;