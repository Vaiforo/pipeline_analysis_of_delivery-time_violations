import csv
from hashlib import sha256
import os
import re
from pathlib import Path
import subprocess

import requests
from src.spark.read_orders import CUSTOMERS_COLUMNS, ORDERS_COLUMNS, validate_csv

from airflow.sdk import dag, get_current_context, task


RAW_DIR = Path("/opt/project/data/raw")


@dag(dag_id="orders_pipeline", schedule=None, params={"batch_month": "2018-05"}, max_active_runs=1)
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

    @task(retries=2)
    def load_and_publish(batch: dict[str, str]) -> None:
        partition = int(batch["batch_month"].replace("-", ""))

        clear_dir = Path(batch["output"]) / "clear-orders"

        if not (clear_dir / "_SUCCESS").is_file():
            raise FileNotFoundError(
                f"Выгрузка Spark не завершена: {clear_dir}")

        relative_dir = clear_dir.relative_to("/opt/project/data/processed")
        parquet_path = f"spark/{relative_dir.as_posix()}/part-*.parquet"

        insert_sql = Path(
            "/opt/project/sql/core/insert_fact_orders_stage.sql"
        ).read_text(encoding="utf-8-sig")

        with requests.Session() as session:
            session.auth = (
                os.environ["CLICKHOUSE_USER"],
                os.environ["CLICKHOUSE_PASSWORD"]
            )

            def query(sql: str, **params: str) -> str:
                response = session.post(
                    "http://clickhouse:8123",
                    params={
                        "wait_end_of_query": "1",
                        **{f"param_{name}": value for name, value in params.items()}
                    },
                    data=sql.encode("utf-8"),
                    timeout=(5, 120)
                )

                if not response.ok:
                    raise RuntimeError(
                        f"ClickHouse {response.status_code} : {response.text}")

                return response.text.strip()

            expected_rows = int(query(
                "SELECT count() FROM file({parquet_path:String}, 'Parquet')",
                parquet_path=parquet_path
            ))

            if expected_rows == 0:
                raise ValueError(f"Пустая выгрузка за {batch['batch_month']}")

            query("TRUNCATE TABLE dwh.fact_orders_stage")

            query(insert_sql, parquet_path=parquet_path)

            rows, unique_orders, wrong_month, rejected = map(int, query(f"""
                SELECT
                    count(),
                    uniqExact(order_id),
                    countIf(toYYYYMM(order_date) != {partition}),
                    countIf(reject_reason IS NOT NULL)
                FROM dwh.fact_orders_stage
                FORMAT TabSeparated
            """).split("\t"))

            if rows != expected_rows or rows != unique_orders or wrong_month or rejected:
                raise ValueError(
                    f"Проверка stage не прошла: expected={expected_rows}, rows={rows}, "
                    f"unique_orders={unique_orders}, wrong_month={wrong_month}, "
                    f"rejected={rejected}"
                )

            query(f"""
                ALTER TABLE dwh.fact_orders
                REPLACE PARTITION {partition} FROM dwh.fact_orders_stage
            """)

            print(
                f"Опубликовано: month={batch['batch_month']} rows={rows}", flush=True)

    load_and_publish(transform_orders(validate_inputs()))


orders_pipeline()
