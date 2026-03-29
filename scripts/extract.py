from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from scripts.utils import (
    DEFAULT_CONFIG_PATH,
    ensure_runtime_paths,
    load_config,
    project_path,
    read_pipeline_state,
    setup_logger,
    utc_now_iso,
)


def flatten_weather_payload(payload: dict[str, Any], location_name: str) -> list[dict[str, Any]]:
    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])
    temperatures = hourly.get("temperature_2m", [])
    apparent_temperatures = hourly.get("apparent_temperature", [])
    humidities = hourly.get("relative_humidity_2m", [])
    precipitation = hourly.get("precipitation", [])

    row_count = len(times)
    if not all(len(series) == row_count for series in (temperatures, apparent_temperatures, humidities, precipitation)):
        raise ValueError("Hourly arrays do not have matching lengths.")

    records: list[dict[str, Any]] = []
    for index, observed_at in enumerate(times):
        normalized_timestamp = pd.to_datetime(observed_at, utc=True).isoformat()
        records.append(
            {
                "location_name": location_name,
                "latitude": float(payload.get("latitude", 0.0)),
                "longitude": float(payload.get("longitude", 0.0)),
                "observed_at": normalized_timestamp,
                "temperature_c": temperatures[index],
                "apparent_temperature_c": apparent_temperatures[index],
                "relative_humidity": humidities[index],
                "precipitation_mm": precipitation[index],
                "source_updated_at": normalized_timestamp,
            }
        )

    return records


def filter_incremental_records(
    records: list[dict[str, Any]], last_run_at: str | None
) -> list[dict[str, Any]]:
    if not last_run_at:
        return sorted(records, key=lambda record: record["source_updated_at"])

    watermark = pd.to_datetime(last_run_at, utc=True)
    return sorted(
        (
            record
            for record in records
            if pd.to_datetime(record["source_updated_at"], utc=True) > watermark
        ),
        key=lambda record: record["source_updated_at"],
    )


def load_source_payload(config: dict[str, Any]) -> dict[str, Any]:
    source_config = config["source"]
    mode = source_config["mode"].lower()

    if mode == "sample":
        sample_path = project_path(source_config["sample_file"])
        with sample_path.open("r", encoding="utf-8") as sample_file:
            return json.load(sample_file)

    if mode == "api":
        response = requests.get(
            source_config["api_url"],
            params={
                "latitude": source_config["latitude"],
                "longitude": source_config["longitude"],
                "hourly": "temperature_2m,apparent_temperature,relative_humidity_2m,precipitation",
                "forecast_days": 2,
                "timezone": source_config["timezone"],
            },
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    raise ValueError(f"Unsupported source mode: {mode}")


def extract_weather_data(
    config_path: str | Path = DEFAULT_CONFIG_PATH,
    incremental: bool = True,
) -> dict[str, Any]:
    config = load_config(config_path)
    ensure_runtime_paths(config)
    log_file = project_path(config["paths"]["log_file"])
    logger = setup_logger("extract", log_file)

    state_file = project_path(config["paths"]["state_file"])
    last_run_at = read_pipeline_state(state_file).get("last_run_at") if incremental else None

    payload = load_source_payload(config)
    all_records = flatten_weather_payload(payload, config["source"]["location_name"])
    extracted_records = filter_incremental_records(all_records, last_run_at)

    raw_dir = project_path(config["paths"]["raw_dir"])
    extract_timestamp = pd.Timestamp.now(tz="UTC").strftime("%Y%m%dT%H%M%SZ")
    raw_path = raw_dir / f"weather_extract_{extract_timestamp}.json"
    raw_payload = {
        "extracted_at": utc_now_iso(),
        "incremental": incremental,
        "last_run_at": last_run_at,
        "record_count": len(extracted_records),
        "records": extracted_records,
    }

    with raw_path.open("w", encoding="utf-8") as raw_file:
        json.dump(raw_payload, raw_file, indent=2)

    logger.info(
        "Extraction completed with %s new records from %s source records.",
        len(extracted_records),
        len(all_records),
    )

    return {
        "raw_path": str(raw_path),
        "record_count": len(extracted_records),
        "last_run_at": last_run_at,
        "incremental": incremental,
    }


if __name__ == "__main__":
    print(json.dumps(extract_weather_data(), indent=2))
