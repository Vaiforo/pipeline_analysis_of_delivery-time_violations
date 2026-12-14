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

## Trino

### Веб-интерфейс и редактор SQL

Историю запросов и их статус смотрим во встроенном интерфейсе Trino. Входим с именем `trino`, поле пароля оставляем пустым. [Trino Web UI](http://127.0.0.1:8082/ui/)

Для выполнения SQL открываем SQLPad. Входим как `admin@sqlpad.local` с локальным паролем по умолчанию `dev_sqlpad_password`, выбираем подключение **Trino**, вставляем запрос и нажимаем **Run**. [SQLPad](http://127.0.0.1:8083/)

### Таблицы и отчёт SLA

В Trino обращаемся к таблицам по полному имени `каталог.схема.таблица`:

- `clickhouse.dwh.fact_orders` — опубликованные заказы в ClickHouse.
- `postgresql.public.warehouse_routes` — справочник складов и целевых показателей в PostgreSQL.

Если справочник ещё не загружен, выполняем из корня проекта:

```powershell
uv run python src/load_routes.py
```

Запрос отчёта объединяет заказы со справочником и рассчитывает долю доставок вовремя и отклонение от цели по месяцу оформления и штату. Открываем файл и выполняем его содержимое в SQLPad с подключением **Trino**. [delivery_sla.sql](sql/marts/delivery_sla.sql)

## Ручной запуск

### Обработка в Spark

Поднимаем сервисы по шагам из раздела [«Подготовка к запуску»](#подготовка-к-запуску). Запускаем PySpark из контейнера `airflow`: его драйвер и `spark-worker` могут записывать данные в общий каталог. [Скрипт обработки](src/spark/transform_orders.py)

```powershell
$month = "2018-05"
docker compose -f compose.yaml -f compose.lock.yaml exec airflow spark-submit `
  --master spark://spark-master:7077 `
  --deploy-mode client `
  --conf spark.driver.host=airflow `
  --conf spark.driver.bindAddress=0.0.0.0 `
  /opt/project/src/spark/transform_orders.py `
  --month "$month" `
  --orders "/opt/project/data/raw/orders/$month.csv" `
  --customers /opt/project/data/raw/olist_customers_dataset.csv `
  --output "/opt/project/data/processed/$month/"
```

Spark сохраняет `clear-orders/` и `rejected-orders/` в `data/processed/<месяц>/`. Если старый майский каталог был создан из `spark-master` и запуск падает при `overwrite`, переименовываем его в PowerShell и повторяем команду:

```powershell
$backup = "data/processed/2018-05-backup-$(Get-Date -Format yyyyMMdd-HHmmss)"
Move-Item -LiteralPath "data/processed/2018-05" -Destination $backup
```

### Ручная загрузка мая в ClickHouse

Открываем веб-интерфейс ClickHouse и входим с логином `dwh` и локальным паролем `dev_password`. [ClickHouse Play](http://localhost:8123/play)

При необходимости проверяем, что ClickHouse видит ручную выгрузку:

```sql
SELECT *
FROM file('spark/2018-05/clear-orders/part-*.parquet', 'Parquet')
LIMIT 10;
```

1. Если таблиц ещё нет, выполняем оба `CREATE TABLE` для `dwh.fact_orders` и `dwh.fact_orders_stage`. [Создание таблиц](sql/core/create_fact_orders.sql)
2. По очереди выполняем `DROP PARTITION` и `INSERT` из скрипта загрузки. Первая команда очищает майскую партицию в stage, вторая загружает туда Parquet из `data/processed/2018-05/clear-orders/`. [Загрузка мая](sql/core/load_fact_orders_stage.sql)
3. Выполняем проверочный `SELECT` из того же скрипта. Сверяем `rows` с `clear_rows` из лога Spark и убеждаемся, что `rows` совпадает с `unique_orders`. Если числа сходятся, выполняем `REPLACE PARTITION`, чтобы опубликовать май в `dwh.fact_orders`.
