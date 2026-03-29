# ETL Airflow Pipeline

Production-grade ETL pipeline built with Apache Airflow, Python, PostgreSQL, and Docker. The project demonstrates task orchestration, incremental loading, data validation, SQL optimization, and containerized local deployment in a format that maps well to Data Engineer and Database Developer roles.

## Project Overview

This pipeline ingests weather data from either a local sample source or the Open-Meteo API, validates the dataset, transforms it into an analytics-ready schema, and loads it into PostgreSQL with idempotent upserts. Airflow orchestrates the pipeline and keeps the workflow production-oriented with retries, task dependencies, and incremental processing based on the latest processed timestamp.

## Architecture

```mermaid
flowchart LR
    A["Sample JSON / Weather API"] --> B["Extract"]
    B --> C["Validate"]
    C --> D["Transform"]
    D --> E["Load to PostgreSQL"]
    E --> F["Analytics View"]
    E --> G["Pipeline State / Watermark"]
    E --> H["Airflow Notification"]
```

## Key Features

- Incremental loading using a persisted `last_run_at` watermark
- Airflow DAG scheduling with retries and task dependency management
- Validation checks for nulls, duplicates, and schema requirements
- Dockerized Airflow and PostgreSQL environment
- SQL DDL, indexes, and analytics view creation
- Logging to `logs/pipeline.log` for easier debugging and monitoring

## Tech Stack

- Apache Airflow
- Python
- PostgreSQL
- Docker Compose
- pandas
- SQLAlchemy
- Pytest

## Project Structure

```text
etl-airflow-pipeline/
├── dags/
├── scripts/
├── sql/
├── config/
├── logs/
├── tests/
├── docker/
├── data/
├── requirements.txt
├── README.md
└── .env.example
```

## Quick Start

1. Review `.env` and update any credentials if needed.
2. Start the platform:

   ```bash
   cd docker
   docker compose up airflow-init
   docker compose up -d
   ```

3. Open Airflow at `http://localhost:8081`.
4. Trigger either:
   - `weather_etl_pipeline` for a daily batch example
   - `incremental_weather_etl` for the hourly incremental workflow

## Validation and Incremental Logic

- Required columns are enforced before loading.
- Duplicate business keys are dropped before writing to PostgreSQL.
- The latest `source_updated_at` is stored in `data/processed/pipeline_state.json`.
- Only records newer than the saved watermark are processed on the incremental DAG.

## Suggested Screenshots for Portfolio

- Airflow DAG graph view
- Airflow task success logs
- PostgreSQL `weather_readings` table
- `daily_weather_summary` analytics view

## Resume Impact Line

Built a production-ready ETL pipeline using Apache Airflow with incremental data loading, Dockerized deployment, validation checks, and optimized SQL transformations for scalable data processing.

## Next Improvements

- Add Slack or email alerts on DAG failure
- Add Great Expectations or dbt tests
- Add a Streamlit dashboard for pipeline metrics
- Extend the pipeline with another data source for enrichment
