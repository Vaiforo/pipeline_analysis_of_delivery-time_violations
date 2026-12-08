import pandas as pd


def main() -> None:
    orders = pd.read_csv("data/raw/olist_orders_dataset.csv")
    order_purchase_date = pd.to_datetime(orders["order_purchase_timestamp"])

    for month_num in (5, 6):
        month_num_orders = orders.loc[order_purchase_date.dt.month.eq(
            month_num) & order_purchase_date.dt.year.eq(2018)]

        month_num_orders.to_csv(
            f"data/raw/orders/2018-{month_num:02d}.csv", index=None)


if __name__ == "__main__":
    main()
