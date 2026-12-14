import csv
import subprocess
from decimal import Decimal, InvalidOperation
from io import StringIO
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parents[1]
CSV_PATH = PROJECT_DIR / "data" / "warehouse_routes.csv"
COLUMNS = ["customer_state", "warehouse_id", "target_pct"]


def main() -> None:
    copy_data = StringIO()
    writer = csv.writer(copy_data, lineterminator="\n")
    row_count = 0

    with CSV_PATH.open(encoding="utf-8-sig", newline="") as source:
        rows = csv.reader(source, delimiter=";")
        if next(rows, None) != COLUMNS:
            raise ValueError(f"Ожидался заголовок: {';'.join(COLUMNS)}")

        for line_num, row in enumerate(rows, start=2):
            if len(row) != len(COLUMNS):
                raise ValueError(f"Строка {line_num}: ожидались три колонки")

            state, warehouse_id, raw_target = (value.strip() for value in row)
            if not (len(state) == 2 and state.isascii() and state.isalpha() and state.isupper()):
                raise ValueError(
                    f"Строка {line_num}: неверный код штата {state!r}")
            if not warehouse_id or "\n" in warehouse_id or "\r" in warehouse_id:
                raise ValueError(
                    f"Строка {line_num}: неверный идентификатор склада")

            try:
                target_pct = Decimal(raw_target.removesuffix("%"))
            except InvalidOperation as error:
                raise ValueError(
                    f"Строка {line_num}: неверный процент {raw_target!r}") from error
            if not target_pct.is_finite() or not 0 <= target_pct <= 100:
                raise ValueError(
                    f"Строка {line_num}: процент должен быть от 0 до 100")

            writer.writerow((state, warehouse_id, target_pct))
            row_count += 1

    sql = f"""
            BEGIN;

            CREATE TABLE IF NOT EXISTS public.warehouse_routes (
                customer_state text PRIMARY KEY,
                warehouse_id text NOT NULL,
                target_pct numeric(5,2) NOT NULL CHECK (target_pct BETWEEN 0 AND 100)
            );

            CREATE TEMP TABLE routes_import (LIKE public.warehouse_routes) ON COMMIT DROP;

            COPY routes_import (customer_state, warehouse_id, target_pct) FROM STDIN WITH (FORMAT csv);
            {copy_data.getvalue()}\\.
            INSERT INTO public.warehouse_routes (customer_state, warehouse_id, target_pct)
            SELECT customer_state, warehouse_id, target_pct FROM routes_import
            ON CONFLICT (customer_state) DO UPDATE SET
                warehouse_id = EXCLUDED.warehouse_id,
                target_pct = EXCLUDED.target_pct;

            COMMIT;
            """

    subprocess.run(
        [
            "docker", "compose", "-f", "compose.yaml", "-f", "compose.lock.yaml",
            "exec", "-T", "postgres", "psql", "-X", "-U", "dwh", "-d", "logistics",
            "-v", "ON_ERROR_STOP=1",
        ],
        cwd=PROJECT_DIR,
        input=sql,
        encoding="utf-8",
        check=True,
    )
    print(f"Загружено или обновлено маршрутов: {row_count}")


if __name__ == "__main__":
    main()
