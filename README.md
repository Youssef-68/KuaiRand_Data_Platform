# KuaiRand Data Platform

An extensible, local-first data platform for processing, integrating, and analyzing the KuaiRand recommendation dataset. Built to support reliable data workflows, advanced analytics, and future machine learning applications.

## Overview

KuaiRand Data Platform is a data platform project built around the KuaiRand recommendation dataset.

The project currently focuses on establishing a reliable data foundation through data ingestion, validation, distributed processing, data integration, analytical data modeling, and PostgreSQL loading.

Its architecture is designed to evolve beyond the initial pipeline, supporting future extensions in workflow orchestration, analytics, and machine learning.

## Architecture

```text
KuaiRand Dataset
       |
       v
Python Ingestion & Validation
       |
       v
Bronze Layer (Raw Data)
       |
       v
PySpark Processing
       |
       v
Silver Layer (Cleaned Data)
       |
       v
Data Integration
       |
       v
Gold Layer (Analytical Data)
       |
       v
PostgreSQL
       |
       v
Analytics & Future Applications
```

The platform follows a local-first architecture: data storage, processing, and database operations run locally without depending on cloud infrastructure.

## Current Implementation

- **Data Ingestion:** Source data validation and raw data organization.
- **Data Processing:** PySpark transformations for interactions, users, and video features.
- **Medallion Architecture:** Bronze, Silver, and Gold data layers.
- **Data Integration:** Integration of interaction records with user and video features.
- **Analytical Modeling:** Gold datasets for user engagement, video performance, daily activity, and random exposure analysis.
- **Database Integration:** Loading analytical datasets into PostgreSQL.
- **Data Quality:** Schema, processing, integration, and Gold-layer validation tests.
- **Pipeline Execution:** A centralized Python runner that executes stages sequentially, handles failures, and records pipeline execution metadata.

## Technology Stack

| Area | Technologies |
|---|---|
| Programming | Python |
| Distributed Processing | Apache Spark (PySpark) |
| Data Storage | CSV, Parquet |
| Database | PostgreSQL |
| Data Manipulation | PyArrow |
| Testing | Pytest |
| Version Control | Git, GitHub |

## Analytical Data Outputs

The current Gold layer contains:

| Dataset | Rows |
|---|---:|
| User Engagement | 1,000 |
| Video Performance | 4,371,868 |
| Daily Activity | 31 |
| Random Exposure Analysis | 48 |

These datasets provide a foundation for further analytical exploration and machine learning applications.

## Project Structure

```text
KuaiRand_Data_Platform/
├── config/
├── database/
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── dags/
├── ingestion/
├── logs/
├── processing/
├── tests/
├── utils/
├── pipeline_runner.py
├── requirements.txt
└── README.md
```

Raw data, generated datasets, environment files, and runtime logs are excluded from version control.

## Setup & Execution

### 1. Clone the repository

```bash
git clone https://github.com/Youssef-68/KuaiRand_Data_Platform.git
cd KuaiRand_Data_Platform
```

### 2. Create and activate the environment

```bash
conda create -n kuairand_env python=3.12 -y
conda activate kuairand_env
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

Create the PostgreSQL database and application role, then apply the SQL schema in `database/` using a database account with the required privileges.

### 6. Prepare the dataset

Download the KuaiRand dataset from its official repository and place the required source files in the directory expected by the ingestion validator.

### 7. Run the pipeline

```bash
python pipeline_runner.py
```

### 8. Run tests

```bash
pytest -v
```

## Testing

The project includes automated tests covering:

- Source data validation
- Data schemas
- Interaction, user, and video processing
- Data integration
- Gold analytical outputs and data quality
- Pipeline execution and failure handling

Latest test result: **51 passed, 1 warning**.

## Roadmap

The platform is intended to evolve through several development stages:

- [x] Local data ingestion and validation
- [x] Bronze, Silver, and Gold processing layers
- [x] Data integration and analytical modeling
- [x] PostgreSQL integration
- [x] Automated testing and centralized pipeline execution
- [ ] Workflow orchestration with Apache Airflow
- [ ] Enhanced pipeline monitoring and observability
- [ ] Advanced analytical use cases and dashboards
- [ ] Machine learning and recommendation modeling

## Dataset

This project uses the KuaiRand dataset.

Original dataset and research resources: [KuaiRand – GitHub](https://github.com/chongminggao/KuaiRand).

Please refer to the original repository for dataset details and usage terms.

## Project Status

The initial local data platform and pipeline foundation are implemented. Further engineering, analytical, and machine learning capabilities will be developed incrementally.

---

**Built as an evolving data platform project.**
