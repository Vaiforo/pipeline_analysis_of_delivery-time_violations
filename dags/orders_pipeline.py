import csv
from hashlib import sha256
import re
from pathlib import Path
import subprocess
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

    @task
    def transform_orders(batch: dict[str, str]) -> dict[str, str]:
        run_id = get_current_context()["run_id"]
        run_key = sha256(run_id.encode("utf-8")).hexdigest()[:16]
        month = batch["batch_month"]
        output = f"/opt/project/data/processed/runs/{month}/{run_key}"

        print(f"Spark output: {output}", flush=True)

        subprocess.run(
            [
                "spark-submit",
                "--master", "spark://spark-master:7077",
                "--deploy-mode", "client",
                "--conf", "spark.driver.host=airflow",
                "--conf", "spark.driver.bindAddress=0.0.0.0",
                "/opt/project/src/spark/transform_orders.py",
                "--month", month,
                "--orders", batch["orders"],
                "--customers", batch["customers"],
                "--output", output,
            ],
            check=True
        )

        return {"batch_month": month, "output": output}

    transform_orders(validate_inputs())


orders_pipeline()
