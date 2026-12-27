
#!/usr/bin/env bash

set -Eeuo pipefail

source "$(dirname "$0")/common.sh"


show_help() {
    cat <<EOF
Usage:
  bash bash/load.sh
  bash bash/load.sh --count 1000
  bash bash/load.sh --count 10000 --interval 0
  bash bash/load.sh --interval 0.05

Examples:
  bash bash/load.sh
  bash bash/load.sh --count 100
  bash bash/load.sh --count 1000 --interval 0
EOF
}



for arg in "$@"; do
    if [[ "$arg" == "-h" || "$arg" == "--help" ]]; then
        show_help
        exit 0
    fi
done



require_docker
require_project_files


if [[ ! -f "$PROJECT_DIR/data.csv" ]]; then
    echo "Ошибка: файл data.csv не найден."
    echo "Поместите data.csv в корневую папку проекта."
    exit 1
fi

if [[ ! -f "$PROJECT_DIR/stream_generator.py" ]]; then
    echo "Ошибка: stream_generator.py не найден."
    exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
    echo "Ошибка: Python 3 не установлен."
    exit 1
fi

if ! dc ps --services --filter status=running | grep -q '^kafka$'; then
    echo "Ошибка: Kafka не запущена."
    echo "Сначала выполните: bash bash/start.sh"
    exit 1
fi


cd "$PROJECT_DIR"

echo "Project directory: $PROJECT_DIR"
echo "Starting stream_generator.py..."

python3 stream_generator.py "$@"

echo "Kafka loading completed"
