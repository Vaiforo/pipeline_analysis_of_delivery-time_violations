# Построение пайплайна: по каким складам маркетплейс чаще нарушает обещанные сроки доставки

Датасет проекта - [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

В работе используются два исходных CSV - [клиенты](data/raw/olist_customers_dataset.csv.dvc) и [заказы](data/raw/olist_orders_dataset.csv.dvc).

## Идея решения
Команда логистики хочет видеть, в каких штатах и по каким складам маркетплейс чаще нарушает обещанные сроки доставки. Нужно собрать пайплайн, который загружает заказы по месяцам и выдаёт отчёт с фактической долей доставок вовремя, целевым показателем и отклонением от цели.

## Запуск

### Подготовка данных

[Скрипт загрузки](src/raw_scripts/download_dataset.py) скачивает с Kaggle только CSV с клиентами и заказами и сохраняет их в `data/raw/`.

```powershell
uv sync --locked
uv run python src/raw_scripts/download_dataset.py
```

[Скрипт подготовки заказов](src/raw_scripts/execute_may_june_from_raw.py) разбивает заказы по дате оформления и сохраняет выборки за май и июнь 2018 года в `data/raw/orders/`.

```powershell
uv run python src/raw_scripts/execute_may_june_from_raw.py
```

### Обработка в Spark

Spark и ClickHouse с версиями образов, зафиксированны в [compose.lock.yaml](compose.lock.yaml). Сервисы и общие каталоги описаны в [compose.yaml](compose.yaml).

```powershell
New-Item -ItemType Directory -Force ./data/processed | Out-Null
docker compose -f compose.yaml -f compose.lock.yaml up -d
```

[Скрипт обработки](src/spark/transform_orders.py) проверяет заголовки CSV и месяц оформления заказов, удаляет дубли и отбирает заказы из нужных штатов. У доставленных заказов проверяются формат дат и наличие фактической и ожидаемой дат доставки. Отдельная проверка ищет повторяющиеся `customer_id` в списке клиентов. В консоль выводятся количества входных строк, дублей, отфильтрованных и отклонённых заказов, а также строк на выходе.

```powershell
$month = "2018-05"
docker compose -f compose.yaml -f compose.lock.yaml exec -w /opt/project spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.driver.host=spark-master `
  src/spark/transform_orders.py `
  --month "$month" `
  --orders "data/raw/orders/$month.csv" `
  --customers data/raw/olist_customers_dataset.csv `
  --output "data/processed/$month/"
```

### Чтение результата в ClickHouse

ClickHouse читает Parquet из общего каталога. Например, этот запрос покажет до 10 строк с мая:

```sql
SELECT *
FROM file('spark/2018-05/clear-orders/part-*.parquet', 'Parquet')
LIMIT 10;
```

### Запись мая в ClickHouse

После обработки мая в Spark открыаем веб-интерфейс ClickHouse и вход с логином `dwh` и паролем `dev_password`. [ClickHouse Play](http://localhost:8123/play)

1. Выполняем по очереди оба `CREATE TABLE`. Они создадут основную таблицу `dwh.fact_orders` и промежуточную `dwh.fact_orders_stage`. [Создание таблиц](sql/core/create_fact_orders.sql)

2. Выполняем `DROP PARTITION`, затем `INSERT`. Первая команда очищает майскую партицию в промежуточной таблице, вторая загружает в неё Parquet из `data/processed/2018-05/clear-orders/`. [Загрузка мая](sql/core/load_fact_orders_stage.sql)

3. Выполняем проверочный `SELECT` из того же файла. Сверяем `rows` с `clear_rows` из лога Spark и проверяем, что `rows` совпадает с `unique_orders`. Если числа сходятся, выполняем последнюю команду `REPLACE PARTITION`: она опубликует данные за май 2018 года в `dwh.fact_orders`.
