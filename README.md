# Russia Real Estate Streaming Pipeline

Проект демонстрирует потоковую обработку данных о недвижимости с использованием **Apache Kafka**, **ClickHouse** и **Apache Airflow**.

Данные из CSV-файла отправляются в Kafka, затем поступают в ClickHouse. Airflow отслеживает появление новых сообщений и запускает инкрементальную ETL-обработку.

## Архитектура

- **Kafka** — приём и хранение потока сообщений. Используется топик `russia_real_estate_stream` с тремя партициями.
- **ClickHouse** — хранение и обработка данных.
  - `staging` — сырые сообщения, ошибки и представления проверки данных;
  - `storage` — очищенные записи;
  - `data_marts` — агрегированные аналитические витрины.
- **Airflow** — обнаружение новых сообщений и запуск ETL DAG.
- **Python generator** — чтение `data.csv` и отправка строк в Kafka.

## Требования

- Docker Engine и Docker Compose V2;
- Python 3;
- не менее 4 GB оперативной памяти для Docker (рекомендуется больше);
- свободное место на диске для образов и данных.

## Установка и первый запуск

### 1. Подготовка проекта

Склонируйте репозиторий или распакуйте архив проекта. Перейдите в корневую папку, где находится `docker-compose-clickhouse-airflow-kafka-final.yaml`.

### 2. Подготовка скриптов

Выполните из корня проекта:

```bash
chmod +x bash/*.sh
bash bash/setup.sh
```

### 3. Запуск сервисов

```bash
bash bash/start.sh
```

Команда собирает образ Airflow с необходимыми провайдерами и запускает сервисы Kafka, ClickHouse, Keeper и Airflow.

### 4. Инициализация Kafka и ClickHouse

После запуска контейнеров выполните:

```bash
bash bash/init.sh
```

Скрипт создаёт Kafka topic `russia_real_estate_stream` (3 партиции), если он ещё не существует, и выполняет SQL-файл `sql/init.sql` в ClickHouse.

### 5. Настройка подключений Airflow

Перед запуском DAG проверьте наличие двух Airflow Connections:

| Connection ID | Назначение | Параметры подключения |
|---|---|---|
| `click_test` | ClickHouse | Host: `clickhouse-single-node`, Port: `8123`, Login: `admin`, Password: `admin` |
| `kafka_default` | Kafka | Bootstrap servers: `kafka:9092` |


Включите DAG-и `listener` и `russia_real_estate_incremental_etl_dag`, если они выключены.

### 6. Отправка данных

Когда Kafka и ClickHouse запущены, а топик создан, выполните:

```bash
bash bash/load.sh
```

Генератор читает `data.csv` и отправляет записи в Kafka. Для демонстрации качества данных он также отправляет записи с некорректной ценой и отдельные сообщения с некорректным JSON.

DAG `listener` ожидает сообщения в Kafka и запускает `russia_real_estate_incremental_etl_dag`. ETL переносит корректные записи в `storage.russia_real_estate_clean`, а некорректные — в `staging.russia_real_estate_errors`.

| Аргумент | Описание | По умолчанию |
|---|---|---|
| `--count N` | Количество строк CSV для отправки | все строки |
| `--interval S` | Пауза между сообщениями в секундах (например, `0`, `0.05`, `0.2`) | `0.2` |

## Остановка и повторный запуск

Остановить контейнеры, сохранив данные:

```bash
bash bash/stop.sh
```

Запустить проект снова:

```bash
bash bash/start.sh
```

При обычной остановке данные Kafka, ClickHouse и метаданные Airflow сохраняются. Повторно выполнять `init.sh` обычно не требуется, если базы, таблицы и Kafka topic уже созданы.

## Полный сброс данных

Для удаления накопленных данных Kafka и ClickHouse выполните:

```bash
bash bash/reset.sh
```

Скрипт запросит подтверждение `RESET`. Он удаляет:

- сообщения Kafka и offsets consumer groups;
- данные ClickHouse, включая базы `staging`, `storage` и `data_marts`;
- состояние ClickHouse Keeper;
- локальные логи задач Airflow.
