# KuaiRand_Data_Platform

An end-to-end, local-first data engineering pipeline built with **Python, PySpark, Parquet, and PostgreSQL**, using the KuaiRand-1K dataset.
The project demonstrates how raw recommendation-system interaction data can be ingested, validated, transformed, integrated, and converted into analytical datasets through a reproducible batch pipeline.

> **Current version: V1 — Custom Python Orchestration**
>
> Apache Airflow integration is planned for V2. The current version uses a custom Python pipeline runner.

## Architecture

```text
                 KuaiRand Dataset
                        |
                        v
               Python Ingestion
                        |
                        v
                Bronze Layer
                 Raw CSV Files
                        |
                        v
                PySpark Processing
                        |
                        v
                 Silver Layer
             Cleaned & Validated Data
                        |
                        v
                Data Integration
                        |
                        v
                  Gold Layer
              Analytical Datasets
                        |
                        v
                  PostgreSQL
              Analytics & Metadata
                        ^
                        |
              Pipeline Runner
          Execution & Failure Handling
```

## Technology Stack

| Component | Technology |
|---|---|
| Programming Language | Python 3.12 |
| Distributed Processing | Apache Spark / PySpark 4.1.1 |
| Data Storage | Parquet |
| Database | PostgreSQL |
| Database Connectivity | Psycopg 3 |
| Data Access | PyArrow |
| Data Quality & Testing | Pytest |
| Configuration | Python-dotenv |
| Version Control | Git |

## Project Structure

```text
KuaiRand_Pipeline/
│
├── data/
│   ├── bronze/
│   ├── silver/
│   │   ├── interactions/
│   │   ├── users/
│   │   ├── videos_basic/
│   │   ├── videos_statistics/
│   │   └── integrated_interactions/
│   │
│   └── gold/
│       ├── user_engagement/
│       ├── video_performance/
│       ├── daily_activity/
│       └── random_exposure_analysis/
│
├── ingestion/
│   └── validator.py
│
├── processing/
│   ├── schemas.py
│   ├── profiler.py
│   ├── interactions.py
│   ├── users.py
│   ├── videos.py
│   ├── integration.py
│   ├── gold_analytics.py
│   ├── quality_checks.py
│   ├── statistics_checks.py
│   └── gold_quality_checks.py
│
├── database/
│   ├── loader.py
│   └── schema.sql
│
├── utils/
│   └── spark_session.py
│
├── tests/
│
├── dags/
├── config/
├── logs/
│
├── pipeline_runner.py
├── requirements.txt
├── pytest.ini
├── .env.example
└── .gitignore
```

## Data Pipeline

### 1. Bronze Layer — Raw Data

- Stores the original KuaiRand CSV source files locally.
- Validates file existence, non-empty content, headers, and row structure.
- Keeps the original source data unchanged.

### 2. Silver Layer — Data Processing

PySpark transformations are applied to four datasets:

- Interactions
- Users
- Basic video features
- Video statistical features

Processing includes:

- Explicit schema enforcement.
- Data type conversion.
- Missing and invalid value checks.
- Duplicate and unique-key validation.
- Interaction action validation.
- Data profiling and quality checks.

### 3. Data Integration

The processed interaction data is integrated with user and video dimensions.

The integration preserves unmatched interactions and validates key coverage.

### 4. Gold Layer — Analytics

Four analytical datasets are generated:

| Dataset | Description |
|---|---|
| `user_engagement` | User-level engagement metrics |
| `video_performance` | Video-level performance metrics |
| `daily_activity` | Daily interaction trends |
| `random_exposure_analysis` | Comparison of random and standard exposure |

These datasets are stored locally in Parquet format.

### 5. PostgreSQL

Gold datasets are loaded into PostgreSQL under the `analytics` schema.

Additional schemas:

- `metadata`: source and dataset metadata.
- `pipeline`: pipeline execution and task logs.

The loader uses batched PostgreSQL COPY operations and validates loaded record counts.

## Pipeline Orchestration

The current version uses `pipeline_runner.py` to execute the complete pipeline in sequence.

The runner provides:

- Centralized execution.
- Sequential task dependencies.
- Task-level success and failure tracking.
- Pipeline-level execution logging.
- Automatic stopping after a failed task.
- Database loading and record-count validation.
- Guaranteed database connection cleanup.

Pipeline execution is recorded in PostgreSQL.

## Results

The pipeline has been executed successfully on the complete processed dataset.

| Metric | Result |
|---|---:|
| Interaction records | 11,756,073 |
| User records | 1,000 |
| Basic video records | 4,371,868 |
| Video statistical records | 4,371,868 |
| Integrated interaction records | 11,756,073 |
| User engagement records | 1,000 |
| Video performance records | 4,371,868 |
| Daily activity records | 31 |
| Random exposure analysis records | 48 |
| Total Gold records loaded into PostgreSQL | 4,372,947 |

## Testing

The project includes automated tests for:

- Source file validation.
- Schema definitions.
- User processing.
- Interaction processing.
- Video processing.
- Data integration.
- Gold analytics.
- Gold data quality.
- Pipeline execution and failure handling.

**Latest test result: 51 passed.**

Run the test suite:

```bash
pytest -v
```

## Setup and Execution

### Prerequisites

- Python 3.12
- Java 17
- PostgreSQL
- PySpark-compatible local environment

### 1. Clone the repository

```bash
git clone <YOUR_REPOSITORY_URL>
cd KuaiRand_Pipeline
```

### 2. Create and activate a virtual environment

```bash
python -m venv .venv
source .venv/bin/activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure environment variables

```bash
cp .env.example .env
```

Update `.env` with your local PostgreSQL connection settings.

### 5. Prepare the database

Create a PostgreSQL database and configure the required user and permissions.

Apply the database schema:

```bash
psql -d kuairand_db -f database/schema.sql
```

### 6. Prepare the dataset

Download the KuaiRand-1K source dataset and place the required original CSV files in the expected Bronze data directory.

The raw dataset is not included in this repository because of its size.

### 7. Run the pipeline

```bash
python pipeline_runner.py
```

### 8. Run tests

```bash
pytest -v
```

## Dataset

This project uses the KuaiRand-1K recommendation dataset.

Dataset reference: [KuaiRand — Original Research Repository](https://github.com/chongminggao/KuaiRand)

Please refer to the original dataset documentation and license terms before downloading or redistributing the data.

## Future Development — V2

Planned improvements:

- Apache Airflow DAG implementation.
- Scheduled pipeline execution.
- Task retries and dependency management through Airflow.
- Improved pipeline monitoring and observability.

## Project Scope

This is a local-first batch data engineering project.

Data processing and storage are performed locally using PySpark, Parquet, and PostgreSQL. The current version does not require cloud infrastructure or distributed cluster deployment.
