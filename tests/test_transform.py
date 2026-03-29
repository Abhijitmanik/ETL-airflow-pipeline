import pytest

from scripts.transform import transform_records

REQUIRED_COLUMNS = [
    "location_name",
    "observed_at",
    "temperature_c",
    "source_updated_at",
]

UNIQUE_KEY = ["location_name", "observed_at"]


def test_transform_records_deduplicates_and_adds_ingested_at() -> None:
    records = [
        {
            "location_name": "Kolkata",
            "latitude": 22.57,
            "longitude": 88.36,
            "observed_at": "2026-03-29T00:00:00Z",
            "temperature_c": 29.0,
            "apparent_temperature_c": 31.0,
            "relative_humidity": 70,
            "precipitation_mm": 0.0,
            "source_updated_at": "2026-03-29T00:00:00Z",
        },
        {
            "location_name": "Kolkata",
            "latitude": 22.57,
            "longitude": 88.36,
            "observed_at": "2026-03-29T00:00:00Z",
            "temperature_c": 30.0,
            "apparent_temperature_c": 32.0,
            "relative_humidity": 69,
            "precipitation_mm": 0.1,
            "source_updated_at": "2026-03-29T00:05:00Z",
        },
    ]

    transformed = transform_records(records, REQUIRED_COLUMNS, UNIQUE_KEY)
    assert len(transformed.index) == 1
    assert transformed.iloc[0]["temperature_c"] == 30.0
    assert "ingested_at" in transformed.columns


def test_transform_records_raises_when_required_field_is_null() -> None:
    records = [
        {
            "location_name": "Kolkata",
            "latitude": 22.57,
            "longitude": 88.36,
            "observed_at": None,
            "temperature_c": 29.0,
            "apparent_temperature_c": 31.0,
            "relative_humidity": 70,
            "precipitation_mm": 0.0,
            "source_updated_at": "2026-03-29T00:00:00Z",
        }
    ]

    with pytest.raises(ValueError, match="Null values"):
        transform_records(records, REQUIRED_COLUMNS, UNIQUE_KEY)
