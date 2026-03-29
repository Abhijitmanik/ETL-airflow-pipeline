-- Example incremental load pattern for a staging table.
-- Use a saved watermark from the previous successful pipeline run.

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
SELECT
    location_name,
    latitude,
    longitude,
    observed_at,
    temperature_c,
    apparent_temperature_c,
    relative_humidity,
    precipitation_mm,
    source_updated_at,
    NOW()
FROM staging_weather_readings
WHERE source_updated_at > :last_run_time
ON CONFLICT (location_name, observed_at) DO UPDATE
SET
    temperature_c = EXCLUDED.temperature_c,
    apparent_temperature_c = EXCLUDED.apparent_temperature_c,
    relative_humidity = EXCLUDED.relative_humidity,
    precipitation_mm = EXCLUDED.precipitation_mm,
    source_updated_at = EXCLUDED.source_updated_at,
    ingested_at = EXCLUDED.ingested_at;
