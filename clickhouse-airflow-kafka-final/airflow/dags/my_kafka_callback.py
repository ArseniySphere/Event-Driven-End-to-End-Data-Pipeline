
import logging


def check_kafka_message(message):
    value = message.value()

    if not value:
        return False

    logging.info(
        "Kafka message detected: topic=%s partition=%s offset=%s",
        message.topic(),
        message.partition(),
        message.offset(),
    )
    return True


def process_consumed_batch(message):
    value = message.value()

    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")

    logging.info(
        "[Consumed by Airflow] topic=%s partition=%s offset=%s payload_preview=%s",
        message.topic(),
        message.partition(),
        message.offset(),
        str(value)[:120],
    )
