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
        "Task %s failed for DAG %s.",
        context["task_instance"].task_id,
        context["dag"].dag_id,
    )


def run_extract(**_: dict) -> dict:
    return extract_weather_data(config_path=CONFIG_PATH, incremental=False)


def run_transform(ti, **_: dict) -> dict:
    extract_result = ti.xcom_pull(task_ids="extract_weather")
    return transform_weather_data(extract_result["raw_path"], config_path=CONFIG_PATH)


def run_load(ti, dag_run, **_: dict) -> dict:
    transform_result = ti.xcom_pull(task_ids="transform_weather")
    return load_weather_data(
        transform_result["processed_path"],
        pipeline_name="weather_etl_pipeline",
        dag_run_id=dag_run.run_id,
        config_path=CONFIG_PATH,
    )


def notify_completion(ti, **_: dict) -> None:
    load_result = ti.xcom_pull(task_ids="load_weather")
    logging.info(
        "Weather ETL completed. Rows loaded: %s | Watermark: %s",
        load_result["rows_loaded"],
        load_result["watermark"],
    )


default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": log_task_failure,
}

with DAG(
    dag_id="weather_etl_pipeline",
    description="Daily weather ETL pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["etl", "weather", "portfolio"],
) as dag:
    extract_weather = PythonOperator(
        task_id="extract_weather",
        python_callable=run_extract,
    )

    transform_weather = PythonOperator(
        task_id="transform_weather",
        python_callable=run_transform,
    )

    load_weather = PythonOperator(
        task_id="load_weather",
        python_callable=run_load,
    )

    notify = PythonOperator(
        task_id="notify_completion",
        python_callable=notify_completion,
    )

    extract_weather >> transform_weather >> load_weather >> notify
