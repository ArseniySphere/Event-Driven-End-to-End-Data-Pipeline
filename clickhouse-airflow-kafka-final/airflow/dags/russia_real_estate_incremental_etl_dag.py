import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule
from airflow.utils.state import State


CLICKHOUSE_CONN_ID = "click_test"
RAW_TABLE = "staging.russia_real_estate_raw"
VALID_VIEW = "staging.russia_real_estate_valid_view"
ERROR_VIEW = "staging.russia_real_estate_errors_view"
CLEAN_TABLE = "storage.russia_real_estate_clean"
ERROR_TABLE = "staging.russia_real_estate_errors"
DAG_ID = "russia_real_estate_incremental_etl_dag"
MOSCOW_EPOCH = "1970-01-01 00:00:00.000"


def get_clickhouse_hook():
    return ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)


def format_ch_datetime(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def get_processed_watermark(hook):
    query = f"""
        SELECT greatest(
            ifNull(
                (SELECT max(raw_record_inserted_at) FROM {CLEAN_TABLE}),
                toDateTime64('{MOSCOW_EPOCH}', 3, 'Europe/Moscow')
            ),
            ifNull(
                (SELECT max(raw_record_inserted_at) FROM {ERROR_TABLE}),
                toDateTime64('{MOSCOW_EPOCH}', 3, 'Europe/Moscow')
            )
        )
    """
    result = hook.get_first(query)
    if not result or result[0] is None:
        return datetime(1970, 1, 1)
    value = result[0]
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value


def on_failure_alert(context):
    ti = context["task_instance"]
    logging.error(
        "ETL task failed: dag_id=%s task_id=%s run_id=%s",
        ti.dag_id,
        ti.task_id,
        context.get("run_id"),
    )


default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "sla": timedelta(minutes=10),
    "on_failure_callback": on_failure_alert,
}


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    description="Incremental ETL for Russian real-estate Kafka stream",
    tags=["russia_real_estate", "kafka", "clickhouse", "lab8"],
) as dag:

    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql=f"""
            SELECT count()
            FROM {RAW_TABLE}
            WHERE record_inserted_at > greatest(
                ifNull(
                    (SELECT max(raw_record_inserted_at) FROM {CLEAN_TABLE}),
                    toDateTime64('{MOSCOW_EPOCH}', 3, 'Europe/Moscow')
                ),
                ifNull(
                    (SELECT max(raw_record_inserted_at) FROM {ERROR_TABLE}),
                    toDateTime64('{MOSCOW_EPOCH}', 3, 'Europe/Moscow')
                )
            )
        """,
        mode="reschedule",
        poke_interval=15,
        timeout=600,
        soft_fail=False,
    )

    @task(task_id="get_incremental_window")
    def get_incremental_window():
        hook = get_clickhouse_hook()
        watermark = get_processed_watermark(hook)
        result = hook.get_first(
            f"SELECT max(record_inserted_at) FROM {RAW_TABLE}"
        )
        if not result or result[0] is None:
            raise AirflowSkipException("No rows found in the raw table.")

        max_raw_time = result[0]
        if isinstance(max_raw_time, str):
            max_raw_time = datetime.fromisoformat(
                max_raw_time.replace("Z", "+00:00")
            )
        if max_raw_time <= watermark:
            raise AirflowSkipException("No new raw rows to process.")

        window = {
            "inserted_at_start": format_ch_datetime(
                watermark + timedelta(milliseconds=1)
            ),
            "inserted_at_end": format_ch_datetime(
                max_raw_time + timedelta(milliseconds=1)
            ),
        }
        logging.info("Incremental window: %s", window)
        return window

    @task(task_id="load_valid_data")
    def load_valid_data(window):
        hook = get_clickhouse_hook()
        before = hook.get_first(f"SELECT count() FROM {CLEAN_TABLE}")[0]
        start = window["inserted_at_start"]
        end = window["inserted_at_end"]

        hook.run(f"""
            INSERT INTO {CLEAN_TABLE}
            (
                event_time, price, geo_lat, geo_lon, region, building_type,
                level, levels, rooms, area, kitchen_area, object_type,
                raw_record_inserted_at
            )
            SELECT
                event_time, price, geo_lat, geo_lon, region, building_type,
                level, levels, rooms, area, kitchen_area, object_type,
                raw_record_inserted_at
            FROM {VALID_VIEW}(
                inserted_at_start = '{start}',
                inserted_at_end = '{end}'
            )
        """)

        after = hook.get_first(f"SELECT count() FROM {CLEAN_TABLE}")[0]
        inserted = after - before
        logging.info("Inserted valid rows: %s", inserted)
        return inserted

    @task(task_id="load_error_data")
    def load_error_data(window):
        hook = get_clickhouse_hook()
        before = hook.get_first(f"SELECT count() FROM {ERROR_TABLE}")[0]
        start = window["inserted_at_start"]
        end = window["inserted_at_end"]

        hook.run(f"""
            INSERT INTO {ERROR_TABLE}
            (
                price, date, time, geo_lat, geo_lon, region, building_type,
                level, levels, rooms, area, kitchen_area, object_type,
                _topic, _partition, _offset, _error, _raw_message,
                raw_record_inserted_at, error_reason
            )
            SELECT
                price, date, time, geo_lat, geo_lon, region, building_type,
                level, levels, rooms, area, kitchen_area, object_type,
                _topic, _partition, _offset, _error, _raw_message,
                raw_record_inserted_at, error_reason
            FROM {ERROR_VIEW}(
                inserted_at_start = '{start}',
                inserted_at_end = '{end}'
            )
        """)

        after = hook.get_first(f"SELECT count() FROM {ERROR_TABLE}")[0]
        inserted = after - before
        logging.info("Inserted error rows: %s", inserted)
        return inserted

    @task(task_id="check_results")
    def check_results(valid_rows, error_rows, window):
        hook = get_clickhouse_hook()
    
        raw_query = f"""
            SELECT count()
            FROM {RAW_TABLE}
            WHERE record_inserted_at >=
                toDateTime64('{window["inserted_at_start"]}', 3, 'Europe/Moscow')
              AND record_inserted_at <
                toDateTime64('{window["inserted_at_end"]}', 3, 'Europe/Moscow')
        """
    
        raw_rows = hook.get_first(raw_query)[0]
    
        processed_rows = valid_rows + error_rows
        is_balanced = raw_rows == processed_rows
    
        summary = {
            "raw_rows": raw_rows,
            "inserted_valid_rows": valid_rows,
            "inserted_error_rows": error_rows,
            "total_processed_rows": processed_rows,
            "is_balanced": is_balanced,
        }
    
        logging.info("ETL result: %s", summary)
    
        if not is_balanced:
            raise RuntimeError(
                f"Data balance check failed: raw={raw_rows}, "
                f"processed={processed_rows}"
            )
    
        return summary

    @task(
        task_id="notify",
        trigger_rule=TriggerRule.ALL_DONE,
    )
    def notify(**context):
        dag_run = context["dag_run"]

        task_instances = dag_run.get_task_instances()

        failed_tasks = [
            ti.task_id
            for ti in task_instances
            if ti.task_id != "notify"
            and ti.state in (State.FAILED, State.UPSTREAM_FAILED)
        ]

        if failed_tasks:
            error_message = (
                "ETL PIPELINE FAILED!\n"
                f"DAG: {dag_run.dag_id}\n"
                f"Run ID: {dag_run.run_id}\n"
                f"Failed tasks: {', '.join(failed_tasks)}"
            )

            logging.error(error_message)

        else:
            summary = context["ti"].xcom_pull(
                task_ids="check_results"
            )

            logging.info(
                "ETL completed successfully: %s",
                summary,
            )

    window = get_incremental_window()
    valid_rows = load_valid_data(window)
    error_rows = load_error_data(window)
    summary = check_results(valid_rows, error_rows, window)
    notification = notify()

    wait_for_new_raw_data >> window
    [valid_rows, error_rows] >> summary
    summary >> notification
