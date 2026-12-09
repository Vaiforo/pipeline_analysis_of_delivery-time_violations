import csv
import re
from pathlib import Path

ORDERS_COLUMNS = (
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
)

CUSTOMERS_COLUMNS = (
    "customer_id",
    "customer_unique_id",
    "customer_zip_code_prefix",
    "customer_city",
    "customer_state",
)


def validate_csv(path: Path, expected_columns: tuple[str, ...]) -> None:
    if not path.is_file():
        raise FileNotFoundError(f"CSV не найден: {path}")

    with path.open(encoding="utf-8-sig", newline="") as file:
        header = tuple(next(csv.reader(file), []))

    missing = set(expected_columns) - set(header)
    if missing:
        raise ValueError(
            f"{path.name}: отсутствуют столбцы {', '.join(sorted(missing))}")

    if header != expected_columns:
        raise ValueError(
            f"{path.name}: неверный порядок или лишние столбцы: {header}")
