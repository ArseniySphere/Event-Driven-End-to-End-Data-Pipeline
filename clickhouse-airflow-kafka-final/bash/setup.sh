#!/usr/bin/env bash

set -Eeuo pipefail

source "$(dirname "$0")/common.sh"


require_docker
require_project_files

echo
echo "Checking project files..."

REQUIRED_FILES=(
    "docker-compose-clickhouse-airflow-kafka-final.yaml"
    "kafka/docker-compose-kafka.yaml"
    "clickhouse/docker-compose-clickhouse.yaml"
    "airflow/docker-compose-airflow.yaml"
    "airflow/Dockerfile"
    "stream_generator.py"
)

for file in "${REQUIRED_FILES[@]}"; do
    if [[ -f "$PROJECT_DIR/$file" ]]; then
        echo "[OK] $file"
    else
        echo "[ERROR] Missing: $file"
        exit 1
    fi
done


echo
echo "Checking Compose configuration..."
dc config --quiet

echo
echo "Setup completed."