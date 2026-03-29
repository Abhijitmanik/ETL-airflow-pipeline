CREATE TABLE IF NOT EXISTS weather_readings (
    location_name TEXT NOT NULL,
    latitude NUMERIC(8, 4) NOT NULL,
    longitude NUMERIC(8, 4) NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    temperature_c NUMERIC(5, 2) NOT NULL,
    apparent_temperature_c NUMERIC(5, 2),
    relative_humidity NUMERIC(5, 2),
    precipitation_mm NUMERIC(8, 2),
    source_updated_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (location_name, observed_at)
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    dag_run_id TEXT PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL,
    rows_loaded INTEGER NOT NULL DEFAULT 0,
    watermark TIMESTAMPTZ
);
