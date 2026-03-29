CREATE OR REPLACE VIEW daily_weather_summary AS
SELECT
    DATE(observed_at) AS reading_date,
    location_name,
    COUNT(*) AS records_loaded,
    ROUND(AVG(temperature_c)::numeric, 2) AS avg_temperature_c,
    ROUND(MAX(temperature_c)::numeric, 2) AS max_temperature_c,
    ROUND(SUM(precipitation_mm)::numeric, 2) AS total_precipitation_mm
FROM weather_readings
GROUP BY DATE(observed_at), location_name;
