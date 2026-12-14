WITH
    orders AS (
        SELECT
            date_trunc ('month', order_date) AS order_month,
            from_utf8 (customer_state) AS customer_state,
            from_utf8 (order_status) = 'delivered'
            AND order_delivered_customer_date IS NOT NULL
            AND order_estimated_delivery_date IS NOT NULL AS delivered,
            CAST(order_delivered_customer_date AS date) > CAST(order_estimated_delivery_date AS date) AS late
        FROM
            clickhouse.dwh.fact_orders
    ),
    monthly AS (
        SELECT
            order_month,
            customer_state,
            count_if (delivered) AS delivered_count,
            count_if (
                delivered
                AND late
            ) AS late_count
        FROM
            orders
        GROUP BY
            order_month,
            customer_state
    ),
    fact_properties as (
        SELECT
            order_month,
            customer_state,
            delivered_count,
            late_count,
            DOUBLE '100.0' * (delivered_count - late_count) / NULLIF(delivered_count, 0) AS on_time_pct
        FROM
            monthly
    )
SELECT
    format_datetime (CAST(fp.order_month AS timestamp), 'yyyy-MM') AS order_month,
    fp.customer_state,
    wr.warehouse_id,
    delivered_count,
    late_count,
    on_time_pct,
    target_pct,
    on_time_pct - target_pct as gap_pp
FROM
    fact_properties AS fp
    LEFT JOIN postgresql.public.warehouse_routes AS wr ON fp.customer_state = wr.customer_state
ORDER BY
    order_month,
    fp.customer_state;