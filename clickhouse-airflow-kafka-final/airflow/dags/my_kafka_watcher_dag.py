
from datetime import datetime

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator


KAFKA_CONFIG_ID = "kafka_default"
KAFKA_TOPIC = "russia_real_estate_stream"


with DAG(
    dag_id="listener",
    start_date=datetime(2025, 1, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["kafka", "russia_real_estate", "lab8"],
    description="Kafka watcher: detect messages, consume them and trigger incremental ETL",
) as dag:

    wait_for_signal = AwaitMessageSensor(
        task_id="wait_for_signal",
        kafka_config_id=KAFKA_CONFIG_ID,
        topics=[KAFKA_TOPIC],
        apply_function="my_kafka_callback.check_kafka_message",
        commit_offset=False,
        poll_timeout=1,
        poll_interval=5,
        timeout=60 * 60 * 24,
    )

    consume_messages = ConsumeFromTopicOperator(
        task_id="consume_messages",
        kafka_config_id=KAFKA_CONFIG_ID,
        topics=[KAFKA_TOPIC],
        apply_function="my_kafka_callback.process_consumed_batch",
        commit_cadence="end_of_operator",
        max_messages=100,
        max_batch_size=100,
        poll_timeout=5,
    )

    trigger_etl = TriggerDagRunOperator(
        task_id="run_target_etl",
        trigger_dag_id="russia_real_estate_incremental_etl_dag",
        wait_for_completion=True,
        poke_interval=10,
        deferrable=True,
    )

    wait_for_signal >> consume_messages >> trigger_etl
