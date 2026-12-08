import argparse
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType
from posixpath import join


def main() -> None:
    parser = argparse.ArgumentParser(description="Обработка заказов за месяц")
    parser.add_argument("--month", required=True,
                        help="Месяц в формате YYYY-MM")
    parser.add_argument("--orders", required=True,
                        help="Путь к CSV с заказами")
    parser.add_argument("--customers", required=True,
                        help="Путь к CSV с клиентами")
    parser.add_argument("--output", required=True,
                        help="Каталог для результата")

    args = parser.parse_args()

    spark = SparkSession.builder.appName("transform-orders").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        orders = read_orders(spark=spark, path=args.orders)
        input_rows = orders.count()

        validate_purchase_month(orders, args.month)
        orders = orders.dropDuplicates()
        duplicate_rows = input_rows - orders.count()

        print(
            f"input_rows={input_rows} duplicate_rows={duplicate_rows}", flush=True)

        orders = reject_orders_with_invalid_dates(orders=orders)

        customers = read_customers(spark=spark, path=args.customers)

        orders = filter_orders_by_state_and_reject_duplicates(
            orders=orders, customers=customers, states=["SP", "RJ", "MG"])

        output_counts = orders.agg(
            F.count("*").alias("output_rows"),
            F.count("reject_reason").alias("rejected_rows"),
        ).first()

        print(
            f"output_rows={output_counts['output_rows']} "
            f"rejected_rows={output_counts['rejected_rows']} "
            f"clear_rows={output_counts['output_rows'] - output_counts['rejected_rows']}",
            flush=True,
        )

        clear_orders = orders.filter(F.col("reject_reason").isNull())
        clear_orders = (
            clear_orders
            .withColumn("customer_state", F.element_at("customer_states", 1))
            .drop("customer_states")
        )

        rejected_orders = orders.filter(F.col("reject_reason").isNotNull())

        clear_orders.write.mode("overwrite").parquet(
            join(args.output, "clear-orders"))
        rejected_orders.write.mode("overwrite").parquet(
            join(args.output, "rejected-orders"))
    finally:
        spark.stop()


def read_orders(spark, path):
    orders_schema = StructType([
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("order_status", StringType()),
        StructField("order_purchase_timestamp", StringType()),
        StructField("order_approved_at", StringType()),
        StructField("order_delivered_carrier_date", StringType()),
        StructField("order_delivered_customer_date", StringType()),
        StructField("order_estimated_delivery_date", StringType()),
    ])

    orders = spark.read.schema(orders_schema).option(
        "header", "true").option("enforceSchema", "false").csv(path)
    return orders


def validate_purchase_month(orders, month) -> None:
    purchase_ts = F.try_to_timestamp(
        F.col("order_purchase_timestamp"),
        F.lit("yyyy-MM-dd HH:mm:ss"),
    )
    invalid_orders = orders.filter(
        purchase_ts.isNull() | (F.date_format(purchase_ts, "yyyy-MM") != month)
    )
    if invalid_orders.take(1):
        raise ValueError(
            f"В файле есть заказы с некорректной датой или вне заданного месяца {month}")


def reject_orders_with_invalid_dates(orders):
    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    invalid_fields = []
    for name in date_columns:
        value = F.col(name)
        parsed = F.try_to_timestamp(value, F.lit("yyyy-MM-dd HH:mm:ss"))
        invalid_fields.append(
            F.when(value.isNotNull() & parsed.isNull(), F.lit(name))
        )

    orders = orders.withColumn(
        "invalid_date_columns",
        F.array_compact(F.array(*invalid_fields))
    )

    missing_delivery_date = (
        F.col("order_delivered_customer_date").isNull() | F.col(
            "order_estimated_delivery_date").isNull()
    )

    should_rejected = (
        (F.col("order_status") == "delivered")
        & ((F.size("invalid_date_columns") > 0) | missing_delivery_date)
    )

    orders = orders.withColumn(
        "reject_reason",
        F.when(should_rejected, F.lit("incorrect_date"))
    )

    orders = orders.withColumn(
        "order_status",
        F.when(
            should_rejected,
            F.lit("rejected")
        ).otherwise(F.col("order_status"))
    )

    return orders.drop("invalid_date_columns")


def read_customers(spark, path):
    customers_schema = StructType([
        StructField("customer_id", StringType()),
        StructField("customer_unique_id", StringType()),
        StructField("customer_zip_code_prefix", StringType()),
        StructField("customer_city", StringType()),
        StructField("customer_state", StringType()),
    ])

    customers = spark.read.schema(customers_schema).option(
        "header", "true").option("enforceSchema", "false").csv(path)
    return customers


def filter_orders_by_state_and_reject_duplicates(orders, customers, states):
    customer_info = customers.groupBy("customer_id").agg(
        F.count("*").alias("customer_row_count"),
        F.collect_set("customer_state").alias("customer_states")
    )

    joined = orders.join(customer_info, on="customer_id", how="left")

    selected_states = F.array(*[F.lit(state) for state in states])

    has_state = F.coalesce(F.size("customer_states") > 0, F.lit(False))
    in_selected_states = F.arrays_overlap(
        F.col("customer_states"), selected_states)

    state_counts = joined.agg(
        F.count(F.when(has_state & ~in_selected_states, 1)
                ).alias("other_state_rows"),
        F.count(F.when(~has_state, 1)).alias("unknown_state_rows")
    ).first()

    print(
        f"other_state_rows={state_counts['other_state_rows']} "
        f"unknown_state_rows={state_counts['unknown_state_rows']}",
        flush=True,
    )

    should_reject_duplicate = (
        (F.col("customer_row_count") > 1) &
        ~F.col("order_status").isin("canceled", "rejected")
    )

    return (
        joined.filter(in_selected_states)
        .withColumn(
            "reject_reason",
            F.when(should_reject_duplicate, F.lit("duplicated_customer"))
            .otherwise(F.col("reject_reason"))
        )
        .withColumn(
            "order_status",
            F.when(should_reject_duplicate, F.lit("rejected"))
            .otherwise(F.col("order_status"))
        )
        .drop("customer_row_count")
    )


if __name__ == "__main__":
    main()
