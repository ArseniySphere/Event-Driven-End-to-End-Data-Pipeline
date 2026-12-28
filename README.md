# Russia Real Estate Streaming Pipeline

Проект демонстрирует потоковую обработку данных о недвижимости с использованием **Apache Kafka**, **ClickHouse** и **Apache Airflow**.

Данные из CSV-файла отправляются в Kafka, затем поступают в ClickHouse. Airflow отслеживает появление новых сообщений и запускает инкрементальную ETL-обработку.

## Архитектура

- **Kafka** - приём и хранение потока сообщений. Используется топик `russia_real_estate_stream` с тремя партициями.
- **ClickHouse** - хранение и обработка данных.
  - `staging` - сырые сообщения, ошибки и представления проверки данных;
  - `storage` - очищенные записи;
  - `data_marts` - агрегированные аналитические витрины.
- **Airflow** - обнаружение новых сообщений и запуск ETL DAG.
- **Python generator** - чтение `data.csv` и отправка строк в Kafka.

## Установка и первый запуск

### 1. Подготовка проекта

Склонируйте репозиторий или распакуйте архив проекта. Перейдите в корневую папку.

### 2. Подготовка скриптов

Выполните из корня проекта:

```bash
sudo chmod +x bash/*.sh
sudo bash bash/setup.sh
```

### 3. Запуск сервисов

```bash
sudo bash bash/start.sh
```

Команда собирает образ Airflow с необходимыми провайдерами и запускает сервисы Kafka, ClickHouse, Keeper и Airflow.

### 4. Инициализация Kafka, ClickHouse и Airflow

После запуска контейнеров выполните:

```bash
sudo bash bash/init.sh
```

Скрипт:
- скачивает `data.csv` из Hugging Face в корень проекта, если файл отсутствует;
- создаёт Kafka topic `russia_real_estate_stream` с тремя партициями, если он ещё не существует;
- выполняет SQL-файл `sql/init.sql` в ClickHouse;
- создаёт или обновляет подключения Airflow `click_test` и `kafka_default`.

### 5. Проверка Airflow

Откройте веб-интерфейс Airflow и проверьте наличие DAG:
- `listener`;
- `russia_real_estate_incremental_etl_dag`.


Проверьте подключения:
- `click_test` - ClickHouse;
- `kafka_default` - Apache Kafka.

### 6. Отправка данных

Когда Kafka и ClickHouse запущены, а топик создан, выполните:

```bash
sudo bash bash/load.sh
```

Генератор читает `data.csv` и отправляет записи в Kafka. Для демонстрации качества данных он также отправляет записи с некорректной ценой и отдельные сообщения с некорректным JSON.

DAG `listener` ожидает сообщения в Kafka и запускает `russia_real_estate_incremental_etl_dag`. ETL переносит корректные записи в `storage.russia_real_estate_clean`, а некорректные - в `staging.russia_real_estate_errors`.

| Аргумент | Описание | По умолчанию |
|---|---|---|
| `--count N` | Количество строк CSV для отправки | все строки |
| `--interval S` | Пауза между сообщениями в секундах | `0.2` |

Пример отправки первых 100 строк:

```bash
sudo bash bash/load.sh --count 100
```

### Остановка и повторный запуск

Остановить контейнеры, сохранив данные:

```bash
sudo bash bash/stop.sh
```

Запустить проект снова:

```bash
sudo bash bash/start.sh
```

При обычной остановке данные Kafka, ClickHouse и метаданные Airflow сохраняются. Повторно выполнять `init.sh` обычно не требуется, если базы, таблицы и Kafka topic уже созданы.

### Полный сброс данных

Для удаления накопленных данных Kafka, ClickHouse и Airflow выполните:

```bash
sudo bash bash/reset.sh
```

Скрипт запросит подтверждение `DELETE`. Он удаляет:

- сообщения Kafka и offsets consumer groups;
- данные ClickHouse, включая базы `staging`, `storage` и `data_marts`;
- состояние ClickHouse Keeper;
- метаданные PostgreSQL Airflow, включая историю DAG runs и task instances;
- локальные логи задач Airflow.

Исходный файл `data.csv`, DAG-файлы, конфигурация и SQL-скрипты сохраняются.

**Внимание:** полный сброс безвозвратно удаляет накопленные данные. Перед выполнением убедитесь, что резервная копия не требуется.