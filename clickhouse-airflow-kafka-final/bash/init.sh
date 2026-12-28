
#!/usr/bin/env bash

set -Eeuo pipefail

source "$(dirname "$0")/common.sh"

require_docker
require_project_files

SQL_FILE="$PROJECT_DIR/sql/init.sql"


if [[ ! -f "$SQL_FILE" ]]; then
    echo "ERROR: SQL file not found: $SQL_FILE"
    exit 1
fi


DATA_FILE="$PROJECT_DIR/data.csv"
DATA_URL="https://huggingface.co/datasets/daniilakk/Russia_Real_Estate_2018_2021/resolve/main/data.csv"

echo
echo "Checking source CSV dataset..."

if [[ -s "$DATA_FILE" ]]; then
    echo "data.csv already exists. Skipping download."
else
    echo "Downloading data.csv from Hugging Face..."

    if ! command -v curl >/dev/null 2>&1; then
        echo "ERROR: curl is not installed."
        exit 1
    fi

    TEMP_FILE="$DATA_FILE.tmp"
    rm -f "$TEMP_FILE"

    if curl -fL --retry 3 --retry-delay 5 \
        "$DATA_URL" -o "$TEMP_FILE"; then
        mv "$TEMP_FILE" "$DATA_FILE"
        echo "data.csv downloaded successfully."
    else
        rm -f "$TEMP_FILE"
        echo "ERROR: Failed to download data.csv."
        exit 1
    fi
fi


echo
echo "Waiting for Kafka..."

KAFKA_READY=0

for attempt in $(seq 1 30); do
    if dc exec -T kafka \
        /opt/kafka/bin/kafka-broker-api-versions.sh \
        --bootstrap-server kafka:9092 >/dev/null 2>&1; then
        KAFKA_READY=1
        break
    fi
    sleep 2
done

if [[ "$KAFKA_READY" -ne 1 ]]; then
    echo "ERROR: Kafka is not available."
    exit 1
fi

echo "Kafka is ready."

echo
echo "Creating Kafka topic..."

if ! dc exec -T kafka \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 \
    --list | grep -Fxq "$KAFKA_TOPIC"; then

    dc exec -T kafka \
        /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka:9092 \
        --create \
        --topic "$KAFKA_TOPIC" \
        --partitions 3 \
        --replication-factor 1
else
    echo "Topic already exists."
fi

echo
echo "Waiting for ClickHouse..."

CH_READY=0

for attempt in $(seq 1 30); do
    if dc exec -T clickhouse-single-node \
        clickhouse-client --query "SELECT 1" >/dev/null 2>&1; then
        CH_READY=1
        break
    fi
    sleep 2
done

if [[ "$CH_READY" -ne 1 ]]; then
    echo "ERROR: ClickHouse is not available."
    exit 1
fi

echo "ClickHouse is ready."

echo
echo "Applying SQL initialization..."

dc exec -T clickhouse-single-node \
    clickhouse-client --multiquery < "$SQL_FILE"

echo
echo "SQL initialization completed."

echo
echo "Creating Airflow connections..."

dc exec -T airflow-scheduler python - <<'PY'

import json
from airflow.models import Connection
from airflow.utils.session import create_session

connections = [
    {
        "conn_id": "click_test",
        "conn_type": "clickhouse",
        "host": "192.168.56.101",
        "login": "admin",
        "password": "admin",
        "port": 8123,
        "extra": None,
    },
    {
        "conn_id": "kafka_default",
        "conn_type": "kafka",
        "host": None,
        "login": None,
        "password": None,
        "port": None,
        "extra": json.dumps({
            "bootstrap.servers": "kafka:9092",
            "group.id": "airflow_kafka_watcher_group",
            "security.protocol": "PLAINTEXT",
            "auto.offset.reset": "earliest"
        }),
    }
]


with create_session() as session:
    for config in connections:
        conn = session.query(Connection).filter(
            Connection.conn_id == config["conn_id"]
        ).first()

        if conn is None:
            conn = Connection(conn_id=config["conn_id"])
            session.add(conn)

        for key, value in config.items():
            setattr(conn, key, value)

        print(f"Connection '{config['conn_id']}' created/updated.")

    session.commit()

print("Airflow connections initialized successfully.")
PY

echo "Waiting for Airflow DAGs to be registered"

DAGS_READY=0

for attempt in $(seq 1 30); do
    if dc exec -T airflow-scheduler airflow dags list \
        --output json 2>/dev/null |
        grep -q '"listener"' &&
       dc exec -T airflow-scheduler airflow dags list \
        --output json 2>/dev/null |
        grep -q '"russia_real_estate_incremental_etl_dag"'; then
        DAGS_READY=1
        break
    fi

    sleep 2
done

if [[ "$DAGS_READY" -ne 1 ]]; then
    echo "ERROR: Airflow DAGs were not registered."
    exit 1
fi

echo "DAGs registered."

dc exec -T airflow-scheduler airflow dags unpause listener
dc exec -T airflow-scheduler airflow dags unpause russia_real_estate_incremental_etl_dag

echo "Airflow DAGs enabled."
