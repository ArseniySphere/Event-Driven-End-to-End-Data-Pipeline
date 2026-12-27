#!/usr/bin/env bash

set -Eeuo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$PROJECT_DIR/docker-compose-clickhouse-airflow-kafka-final.yaml"

KAFKA_TOPIC="russia_real_estate_stream"

# Выполнять команды Compose из корня проекта.
dc() {
    docker compose -f "$COMPOSE_FILE" "$@"
}

require_docker() {
    if ! command -v docker >/dev/null 2>&1; then
        echo "Ошибка: Docker не установлен."
        exit 1
    fi

    if ! docker compose version >/dev/null 2>&1; then
        echo "Ошибка: Docker Compose V2 не установлен."
        exit 1
    fi

    if ! docker info >/dev/null 2>&1; then
        echo "Ошибка: Docker не запущен или нет доступа к Docker."
        exit 1
    fi
}

require_project_files() {
    if [[ ! -f "$COMPOSE_FILE" ]]; then
        echo "Ошибка: не найден Compose-файл:"
        echo "$COMPOSE_FILE"
        exit 1
    fi
}

echo "Project directory: $PROJECT_DIR"