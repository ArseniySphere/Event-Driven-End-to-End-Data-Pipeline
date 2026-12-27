
#!/usr/bin/env bash
set -Eeuo pipefail



SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_FILE="$PROJECT_DIR/docker-compose-clickhouse-airflow-kafka-final.yaml"


dc() {
    docker compose -f "$COMPOSE_FILE" "$@"
}


if ! command -v docker >/dev/null 2>&1; then
    echo "ERROR: Docker is not installed or not available in PATH."
    exit 1
fi

if ! docker compose version >/dev/null 2>&1; then
    echo "ERROR: Docker Compose plugin is not available."
    exit 1
fi

if [[ ! -f "$COMPOSE_FILE" ]]; then
    echo "ERROR: Compose file not found:"
    echo "  $COMPOSE_FILE"
    exit 1
fi


KAFKA_DATA="$PROJECT_DIR/kafka/fs/volumes/kafka-data"

CLICKHOUSE_DATA="$PROJECT_DIR/clickhouse/fs/volumes/clickhouse-node-01/db"

KEEPER_DATA="$PROJECT_DIR/clickhouse/fs/volumes/clickhouse-keeper-01/clickhouse"

AIRFLOW_POSTGRES_DATA="$PROJECT_DIR/airflow/volumes/postgres"

AIRFLOW_LOGS="$PROJECT_DIR/airflow/logs"


echo
echo "This operation will permanently delete:"
echo
echo "  - All Kafka messages, topics and offsets"
echo "  - All ClickHouse databases, tables and stored data"
echo "  - All ClickHouse Keeper metadata and state"
echo "  - All Airflow metadata stored in PostgreSQL"
echo "  - Airflow DAG run and task execution history"
echo "  - Airflow task execution logs"
echo
echo "The following will be preserved:"
echo
echo "  - Airflow DAG source files"
echo "  - Airflow configuration"
echo "  - Airflow plugins"
echo "  - CSV source data"
echo "  - Docker Compose files"
echo "  - SQL initialization scripts"
echo
echo "Project directory:"
echo "  $PROJECT_DIR"
echo
echo

read -r -p "Are you sure? Type DELETE to continue: " CONFIRM

if [[ "$CONFIRM" != "DELETE" ]]; then
    echo
    echo "Reset cancelled. No data was deleted."
    exit 0
fi


echo
echo "[1/4] Stopping Docker Compose services..."

dc down --remove-orphans

echo "Containers stopped."


clear_data_directory() {
    local DIR="$1"
    local DESCRIPTION="$2"

    # Do not proceed if the directory is outside the project.
    case "$DIR" in
        "$PROJECT_DIR"/*)
            ;;
        *)
            echo "ERROR: Unsafe directory path: $DIR"
            exit 1
            ;;
    esac

    if [[ -d "$DIR" ]]; then
        echo "Removing $DESCRIPTION..."
        sudo find "$DIR" -mindepth 1 -delete
        echo "$DESCRIPTION removed."
    else
        echo "Directory does not exist, skipping: $DIR"
    fi
}


echo
echo "[2/4] Removing Kafka data..."

clear_data_directory "$KAFKA_DATA" "Kafka messages and offsets"


echo
echo "[3/4] Removing ClickHouse data..."

clear_data_directory "$CLICKHOUSE_DATA" "ClickHouse databases and tables"

clear_data_directory "$KEEPER_DATA" "ClickHouse Keeper metadata"


echo
echo "[4/4] Removing Airflow history..."

clear_data_directory "$AIRFLOW_POSTGRES_DATA" "Airflow PostgreSQL metadata"

clear_data_directory "$AIRFLOW_LOGS" "Airflow execution logs"



echo
echo "Deleted:"
echo "  - Kafka persistent data"
echo "  - ClickHouse databases and tables"
echo "  - ClickHouse Keeper state"
echo "  - Airflow PostgreSQL metadata and history"
echo "  - Airflow execution logs"
echo
echo "Preserved:"
echo "  - DAG files"
echo "  - Configuration"
echo "  - Plugins"
echo "  - Source CSV data"
