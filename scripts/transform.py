from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd

from scripts.utils import DEFAULT_CONFIG_PATH, ensure_runtime_paths, load_config, project_path, setup_logger

OUTPUT_COLUMNS = [
    "location_name",
    "latitude",
    "longitude",
    "observed_at",
    "temperature_c",
    "apparent_temperature_c",
    "relative_humidity",
    "precipitation_mm",
    "source_updated_at",
    "ingested_at",
]


def validate_required_columns(df: pd.DataFrame, required_columns: list[str]) -> None:
    missing_columns = [column for column in required_columns if column not in df.columns]
    if missing_columns:
        raise ValueError(f"Missing required columns: {missing_columns}")


def validate_nulls(df: pd.DataFrame, required_columns: list[str]) -> None:
    null_columns = [column for column in required_columns if df[column].isna().any()]
    if null_columns:
        raise ValueError(f"Null values found in required columns: {null_columns}")


def transform_records(
    records: list[dict[str, Any]],
    required_columns: list[str],
    unique_key: list[str],
) -> pd.DataFrame:
    if not records:
        return pd.DataFrame(columns=OUTPUT_COLUMNS)

    df = pd.DataFrame.from_records(records)
    validate_required_columns(df, required_columns)

    for column in ("observed_at", "source_updated_at"):
        df[column] = pd.to_datetime(df[column], utc=True, errors="coerce")

    numeric_columns = [
        "latitude",
        "longitude",
        "temperature_c",
        "apparent_temperature_c",
        "relative_humidity",
        "precipitation_mm",
    ]
    for column in numeric_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce")

    validate_nulls(df, required_columns)

    df = df.sort_values("source_updated_at")
    df = df.drop_duplicates(subset=unique_key, keep="last")
    df["ingested_at"] = pd.Timestamp.now(tz="UTC")

    return df[OUTPUT_COLUMNS].sort_values("observed_at").reset_index(drop=True)


def transform_weather_data(
    raw_path: str | Path,
    config_path: str | Path = DEFAULT_CONFIG_PATH,
) -> dict[str, Any]:
    config = load_config(config_path)
    ensure_runtime_paths(config)
    log_file = project_path(config["paths"]["log_file"])
    logger = setup_logger("transform", log_file)

    with Path(raw_path).open("r", encoding="utf-8") as raw_file:
        raw_payload = json.load(raw_file)

    required_columns = config["validation"]["required_columns"]
    unique_key = config["validation"]["unique_key"]
    transformed_df = transform_records(raw_payload["records"], required_columns, unique_key)

    processed_dir = project_path(config["paths"]["processed_dir"])
    transform_timestamp = pd.Timestamp.now(tz="UTC").strftime("%Y%m%dT%H%M%SZ")
    processed_path = processed_dir / f"weather_processed_{transform_timestamp}.csv"
    transformed_df.to_csv(processed_path, index=False)

    max_source_updated_at = None
    if not transformed_df.empty:
        max_source_updated_at = transformed_df["source_updated_at"].max().isoformat()

    logger.info(
        "Transformation completed with %s validated records.",
        len(transformed_df.index),
    )

    return {
        "processed_path": str(processed_path),
        "row_count": len(transformed_df.index),
        "max_source_updated_at": max_source_updated_at,
    }


if __name__ == "__main__":
    extracted = project_path("data", "raw")
    latest_extract = sorted(extracted.glob("weather_extract_*.json"))[-1]
    print(json.dumps(transform_weather_data(latest_extract), indent=2))
