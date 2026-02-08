# Spark ETL pipeline

A local Spark ETL pipeline that reads raw CSV events, applies transformations, runs data quality checks, and writes curated parquet output.
Designed to run on a laptop using local mode.

## What this project includes

* Extract from raw CSV
* Transform
  * Type casting and schema enforcement
  * Deduplication
  * Session level aggregation
* Data quality checks
  * Not null checks
  * Uniqueness checks
  * Basic distribution sanity checks
* Load to parquet partitioned by event_date
* CLI runner with JSON config
* Unit tests using a local Spark session

## Quick start

Install Java, then create a virtual environment.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Run the pipeline using included sample data.

```bash
python -m spark_etl.cli run --config configs/pipeline.json
```

Run tests.

```bash
pytest
```

## Output

Curated parquet data is written to `data/curated/` and includes:
* user level daily metrics
* sessions per day
* event counts

