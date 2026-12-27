#!/usr/bin/env bash

set -Eeuo pipefail

source "$(dirname "$0")/common.sh"

require_docker
require_project_files


dc up -d --build

echo
echo "Containers started."
echo "Airflow UI: http://localhost:8080"
echo "ClickHouse HTTP: http://localhost:8123"
echo "Kafka: localhost:9092"