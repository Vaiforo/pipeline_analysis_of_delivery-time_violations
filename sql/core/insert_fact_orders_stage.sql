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
FROM file({parquet_path:String}, 'Parquet');