from scripts.extract import filter_incremental_records, flatten_weather_payload

SAMPLE_PAYLOAD = {
    "latitude": 22.5726,
    "longitude": 88.3639,
    "hourly": {
        "time": [
            "2026-03-28T00:00:00Z",
            "2026-03-28T01:00:00Z",
            "2026-03-29T00:00:00Z",
        ],
        "temperature_2m": [29.1, 28.4, 30.2],
        "apparent_temperature": [32.0, 31.1, 33.5],
        "relative_humidity_2m": [72, 74, 69],
        "precipitation": [0.0, 0.2, 0.0],
    },
}


def test_flatten_weather_payload_returns_expected_shape() -> None:
    records = flatten_weather_payload(SAMPLE_PAYLOAD, "Kolkata")
    assert len(records) == 3
    assert records[0]["location_name"] == "Kolkata"
    assert records[0]["temperature_c"] == 29.1
    assert records[0]["observed_at"].startswith("2026-03-28T00:00:00")


def test_filter_incremental_records_only_returns_new_rows() -> None:
    records = flatten_weather_payload(SAMPLE_PAYLOAD, "Kolkata")
    filtered_records = filter_incremental_records(records, "2026-03-28T00:30:00Z")
    assert len(filtered_records) == 2
    assert filtered_records[0]["observed_at"].startswith("2026-03-28T01:00:00")
