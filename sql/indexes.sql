CREATE INDEX IF NOT EXISTS idx_weather_readings_source_updated_at
    ON weather_readings (source_updated_at);

CREATE INDEX IF NOT EXISTS idx_weather_readings_ingested_at
    ON weather_readings (ingested_at);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status
    ON pipeline_runs (status);
