
#!/usr/bin/env python3

import argparse
import csv
import json
import subprocess
import sys
import time
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent
CSV_FILE = BASE_DIR / "data.csv"
COMPOSE_FILE = BASE_DIR / "docker-compose-clickhouse-airflow-kafka-final.yaml"

TOPIC = "russia_real_estate_stream"

# Значения по умолчанию сохраняют прежнее поведение.
DEFAULT_INTERVAL = 0.2

# Kafka Console Producer запускается внутри контейнера Kafka.
KAFKA_COMMAND = [
    "docker",
    "compose",
    "-f",
    str(COMPOSE_FILE),
    "exec",
    "-T",
    "kafka",
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server",
    "kafka:9092",
    "--topic",
    TOPIC,
    "--producer-property",
    "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
]


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Russia Real Estate Kafka stream generator."
    )

    parser.add_argument(
        "--count",
        type=int,
        default=None,
        help=(
            "Количество исходных строк CSV для обработки. "
            "По умолчанию обрабатывается весь файл."
        ),
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=DEFAULT_INTERVAL,
        help=(
            "Пауза между исходными строками в секундах. "
            "По умолчанию 0.2. Значение 0 отключает задержку."
        ),
    )

    args = parser.parse_args()

    if args.count is not None and args.count <= 0:
        parser.error("--count должен быть положительным числом.")

    if args.interval < 0:
        parser.error("--interval не может быть отрицательным.")

    return args



def send_message(proc, payload):
    """Отправляет одну строку JSON в Kafka Console Producer."""

    if proc.stdin is None:
        raise RuntimeError("Kafka producer stdin is unavailable.")

    proc.stdin.write(payload + "\n")
    proc.stdin.flush()


def create_payload(row):
    """Преобразует строку CSV в JSON."""

    return json.dumps(
        row,
        ensure_ascii=False,
    )



def main():
    args = parse_arguments()

    if not CSV_FILE.exists():
        raise FileNotFoundError(
            f"CSV file not found: {CSV_FILE}"
        )

    if not COMPOSE_FILE.exists():
        raise FileNotFoundError(
            f"Docker Compose file not found: {COMPOSE_FILE}"
        )

    print("Russia Real Estate Kafka Stream Generator")
    print(f"Source: {CSV_FILE}")
    print(f"Topic: {TOPIC}")
    print(
        f"Source rows limit: "
        f"{args.count if args.count is not None else 'ALL'}"
    )
    print(f"Interval: {args.interval} sec")
    print("Fault injection:")
    print("  Every 10th source row: negative price")
    print("  Every 25th source row: additional broken JSON")

    proc = subprocess.Popen(
        KAFKA_COMMAND,
        stdin=subprocess.PIPE,
        text=True,
        bufsize=1,
    )

    source_rows = 0
    sent_messages = 0
    business_errors = 0
    broken_messages = 0

    try:
        with open(
            CSV_FILE,
            "r",
            encoding="utf-8",
            newline="",
        ) as file:

            reader = csv.DictReader(file)

            for row in reader:

                # Ограничиваем число исходных строк CSV.
                if (
                    args.count is not None
                    and source_rows >= args.count
                ):
                    break

                source_rows += 1

                if source_rows % 10 == 0:
                    row["price"] = "-1"
                    business_errors += 1

                    payload = create_payload(row)
                    send_message(proc, payload)
                    sent_messages += 1

                    print(
                        f"[{source_rows}] "
                        f"BUSINESS ERROR: negative price"
                    )

                else:
                    payload = create_payload(row)
                    send_message(proc, payload)
                    sent_messages += 1

                    print(
                        f"[{source_rows}] VALID MESSAGE"
                    )


                if source_rows % 25 == 0:
                    broken_json = (
                        '{"broken_json_payload": 12345'
                    )

                    send_message(proc, broken_json)

                    sent_messages += 1
                    broken_messages += 1

                    print(
                        f"[{source_rows}] BROKEN JSON SENT"
                    )


                if args.interval > 0:
                    time.sleep(args.interval)

    except KeyboardInterrupt:
        print("\nGenerator stopped by user.")

    finally:
        if proc.stdin and not proc.stdin.closed:
            proc.stdin.close()

        return_code = proc.wait()

    print(f"Source CSV rows processed: {source_rows}")
    print(f"Kafka messages sent:       {sent_messages}")
    print(f"Business anomalies:        {business_errors}")
    print(f"Broken JSON messages:      {broken_messages}")
    print(f"Kafka producer exit code:  {return_code}")

    if return_code != 0:
        raise RuntimeError(
            f"Kafka Console Producer exited with code {return_code}."
        )


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"\nERROR: {error}", file=sys.stderr)
        sys.exit(1)
