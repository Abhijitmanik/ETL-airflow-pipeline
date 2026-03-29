from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection

from scripts.utils import (
    DEFAULT_CONFIG_PATH,
    ensure_runtime_paths,
    load_config,
    project_path,
    setup_logger,
    write_pipeline_state,
)

UPSERT_SQL = """
INSERT INTO weather_readings (
    location_name,
    latitude,
    longitude,
    observed_at,
    temperature_c,
    apparent_temperature_c,
    relative_humidity,
    precipitation_mm,
    source_updated_at,
    ingested_at
)
VALUES (
    :location_name,
    :latitude,
    :longitude,
    :observed_at,
    :temperature_c,
    :apparent_temperature_c,
    :relative_humidity,
    :precipitation_mm,
    :source_updated_at,
    :ingested_at
)
ON CONFLICT (location_name, observed_at) DO UPDATE
SET
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    temperature_c = EXCLUDED.temperature_c,
    apparent_temperature_c = EXCLUDED.apparent_temperature_c,
    relative_humidity = EXCLUDED.relative_humidity,
    precipitation_mm = EXCLUDED.precipitation_mm,
    source_updated_at = EXCLUDED.source_updated_at,
    ingested_at = EXCLUDED.ingested_at
"""

PIPELINE_RUN_SQL = """
INSERT INTO pipeline_runs (
    dag_run_id,
    pipeline_name,
    started_at,
    completed_at,
    status,
    rows_loaded,
    watermark
)
VALUES (
    :dag_run_id,
    :pipeline_name,
    :started_at,
    :completed_at,
    :status,
    :rows_loaded,
    :watermark
)
ON CONFLICT (dag_run_id) DO UPDATE
SET
    completed_at = EXCLUDED.completed_at,
    status = EXCLUDED.status,
    rows_loaded = EXCLUDED.rows_loaded,
    watermark = EXCLUDED.watermark
"""


def database_url_from_env() -> str:
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    database = os.getenv("POSTGRES_DB", "analytics")
    user = os.getenv("POSTGRES_USER", "etl_user")
    password = os.getenv("POSTGRES_PASSWORD", "etl_password")
    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"


def execute_sql_files(connection: Connection, file_names: list[str]) -> None:
    for file_name in file_names:
        sql_text = project_path("sql", file_name).read_text(encoding="utf-8")
        statements = [statement.strip() for statement in sql_text.split(";") if statement.strip()]
        for statement in statements:
            connection.execute(text(statement))


def _prepare_rows(df: pd.DataFrame) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for row in df.where(pd.notnull(df), None).to_dict(orient="records"):
        serialized_row: dict[str, Any] = {}
        for key, value in row.items():
            if isinstance(value, pd.Timestamp):
                serialized_row[key] = value.to_pydatetime()
            else:
                serialized_row[key] = value
        rows.append(serialized_row)
    return rows


def upsert_weather_rows(connection: Connection, df: pd.DataFrame) -> int:
    if df.empty:
        return 0

    connection.execute(text(UPSERT_SQL), _prepare_rows(df))
    return len(df.index)


def record_pipeline_run(
    connection: Connection,
    dag_run_id: str,
    pipeline_name: str,
    status: str,
    rows_loaded: int,
    watermark: datetime | None,
) -> None:
    now = datetime.now(timezone.utc)
    connection.execute(
        text(PIPELINE_RUN_SQL),
        {
            "dag_run_id": dag_run_id,
            "pipeline_name": pipeline_name,
            "started_at": now,
            "completed_at": now,
            "status": status,
            "rows_loaded": rows_loaded,
            "watermark": watermark,
        },
    )


def load_weather_data(
    processed_path: str | Path,
    pipeline_name: str = "incremental_weather_etl",
    dag_run_id: str | None = None,
    config_path: str | Path = DEFAULT_CONFIG_PATH,
) -> dict[str, Any]:
    config = load_config(config_path)
    ensure_runtime_paths(config)
    log_file = project_path(config["paths"]["log_file"])
    logger = setup_logger("load", log_file)

    df = pd.read_csv(processed_path, parse_dates=["observed_at", "source_updated_at", "ingested_at"])
    engine = create_engine(database_url_from_env())
    run_id = dag_run_id or f"{pipeline_name}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"

    watermark = None
    if not df.empty:
        watermark = pd.to_datetime(df["source_updated_at"], utc=True).max().to_pydatetime()

    try:
        with engine.begin() as connection:
            execute_sql_files(connection, ["create_tables.sql", "indexes.sql", "transformations.sql"])
            rows_loaded = upsert_weather_rows(connection, df)
            record_pipeline_run(connection, run_id, pipeline_name, "success", rows_loaded, watermark)
    except Exception:
        logger.exception("Load step failed for pipeline %s.", pipeline_name)
        with engine.begin() as connection:
            execute_sql_files(connection, ["create_tables.sql", "indexes.sql"])
            record_pipeline_run(connection, run_id, pipeline_name, "failed", 0, watermark)
        raise

    if watermark is not None:
        state_file = project_path(config["paths"]["state_file"])
        write_pipeline_state(state_file, {"last_run_at": pd.Timestamp(watermark).isoformat()})

    logger.info("Load completed with %s rows written to PostgreSQL.", len(df.index))
    return {
        "dag_run_id": run_id,
        "rows_loaded": len(df.index),
        "watermark": None if watermark is None else pd.Timestamp(watermark).isoformat(),
        "processed_path": str(processed_path),
    }


if __name__ == "__main__":
    processed_files = sorted(project_path("data", "processed").glob("weather_processed_*.csv"))
    if not processed_files:
        raise SystemExit("No processed files found. Run extract.py and transform.py first.")
    print(json.dumps(load_weather_data(processed_files[-1]), indent=2))
