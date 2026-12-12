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

## Airflow

Airflow запускает обработку выбранного месяца в Spark и публикует результат в ClickHouse. Код пайплайна находится в [DAG `orders_pipeline`](dags/orders_pipeline.py).

### Подготовка к запуску

1. Выполняем шаги из раздела [«Подготовка данных»](#подготовка-данных). Для запуска DAG нужны CSV клиентов и файл заказов за выбранный месяц в `data/raw/orders/`.
2. Запускаем сервисы из корня проекта в PowerShell. При первой сборке Compose соберёт образы Airflow и Spark Worker из Dockerfile.

   ```powershell
   New-Item -ItemType Directory -Force ./data/processed | Out-Null
   docker compose -f compose.yaml -f compose.lock.yaml up -d --build
   ```

3. В ClickHouse один раз выполняем оба `CREATE TABLE`, чтобы создать `dwh.fact_orders` и `dwh.fact_orders_stage`. [SQL создания таблиц](sql/core/create_fact_orders.sql)

### Запуск из веб-интерфейса

Входим с логином `admin`. Сгенерированный пароль смотрим внутри контейнера. [Airflow UI](http://localhost:8081)

```powershell
docker compose -f compose.yaml -f compose.lock.yaml exec airflow `
  cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Во вкладке **DAGs** открываем `orders_pipeline`. Если DAG на паузе, включаем его. Нажимаем **Trigger** и в форме запуска указываем `batch_month` в формате `YYYY-MM`. По умолчанию выбран май (`2018-05`). Для обработки июня запускаем DAG с `2018-06`.

### Что делает DAG

1. **`validate_inputs`** проверяет формат `batch_month`, наличие обоих CSV и заголовки файлов, включая порядок столбцов.
2. **`transform_orders`** запускает Spark и сохраняет заказы в `clear-orders/` и `rejected-orders/` внутри `data/processed/runs/<месяц>/<run_key>/`. [Скрипт обработки](src/spark/transform_orders.py)
3. **`load_and_publish`** проверяет, что Spark завершил запись, очищает `dwh.fact_orders_stage` и загружает туда `clear-orders/` текущего запуска. Задача сверяет число строк с Parquet, проверяет уникальность `order_id`, месяц оформления и отсутствие причин отклонения. После проверок `REPLACE PARTITION` публикует выбранный месяц в `dwh.fact_orders`. При повторной попытке промежуточная таблица собирается заново из той же выгрузки. [SQL загрузки](sql/core/insert_fact_orders_stage.sql)

Статус и логи каждой задачи доступны в деталях запуска DAG. После успешного `load_and_publish` в его логе появится строка `Опубликовано` с месяцем и числом строк.
