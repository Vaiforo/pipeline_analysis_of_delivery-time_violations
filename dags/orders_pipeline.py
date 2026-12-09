import csv
import re
from pathlib import Path
from src.spark.read_orders import CUSTOMERS_COLUMNS, ORDERS_COLUMNS, validate_csv

from airflow.sdk import dag, get_current_context, task


RAW_DIR = Path("/opt/project/data/raw")


@dag(dag_id="orders_pipeline", schedule=None, params={"batch_month": "2018-05"})
def orders_pipeline():
    @task
    def validate_inputs() -> dict[str, str]:
        month = get_current_context()["params"]["batch_month"]

        if not isinstance(month, str) or not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", month):
            raise ValueError(
                f"batch_month должен быть строкой в формате YYYY-MM, получено: {month!r}")

        orders_path = RAW_DIR / "orders" / f"{month}.csv"
        customers_path = RAW_DIR / "olist_customers_dataset.csv"

        validate_csv(orders_path, ORDERS_COLUMNS)
        validate_csv(customers_path, CUSTOMERS_COLUMNS)

        return {
            "batch_month": month,
            "orders": str(orders_path),
            "customers": str(customers_path)
        }

    validate_inputs()


orders_pipeline()
