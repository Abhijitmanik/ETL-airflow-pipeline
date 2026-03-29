from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from scripts.extract import extract_weather_data
from scripts.load import load_weather_data
from scripts.transform import transform_weather_data

CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"


def log_task_failure(context: dict) -> None:
    logging.error(
        "Incremental task %s failed for DAG %s.",
        context["task_instance"].task_id,
        context["dag"].dag_id,
    )


def run_extract(**_: dict) -> dict:
    return extract_weather_data(config_path=CONFIG_PATH, incremental=True)


def run_transform(ti, **_: dict) -> dict:
    extract_result = ti.xcom_pull(task_ids="extract_incremental_weather")
    return transform_weather_data(extract_result["raw_path"], config_path=CONFIG_PATH)


def run_load(ti, dag_run, **_: dict) -> dict:
    transform_result = ti.xcom_pull(task_ids="transform_incremental_weather")
    return load_weather_data(
        transform_result["processed_path"],
        pipeline_name="incremental_weather_etl",
        dag_run_id=dag_run.run_id,
        config_path=CONFIG_PATH,
    )


def notify_completion(ti, **_: dict) -> None:
    load_result = ti.xcom_pull(task_ids="load_incremental_weather")
    logging.info(
        "Incremental weather ETL completed. Rows loaded: %s | Watermark: %s",
        load_result["rows_loaded"],
        load_result["watermark"],
    )


default_args = {
    "owner": "data-platform",
    "retries": 3,
    "retry_delay": timedelta(minutes=3),
    "on_failure_callback": log_task_failure,
}

with DAG(
    dag_id="incremental_weather_etl",
    description="Hourly incremental weather ETL pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["etl", "incremental", "portfolio"],
) as dag:
    extract_incremental_weather = PythonOperator(
        task_id="extract_incremental_weather",
        python_callable=run_extract,
    )

    transform_incremental_weather = PythonOperator(
        task_id="transform_incremental_weather",
        python_callable=run_transform,
    )

    load_incremental_weather = PythonOperator(
        task_id="load_incremental_weather",
        python_callable=run_load,
    )

    notify = PythonOperator(
        task_id="notify_incremental_completion",
        python_callable=notify_completion,
    )

    extract_incremental_weather >> transform_incremental_weather >> load_incremental_weather >> notify
