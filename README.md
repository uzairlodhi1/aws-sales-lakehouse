# aws-sales-lakehouse

End-to-end sales analytics data lakehouse built on AWS — ingests raw sales events into S3 (Bronze layer), applies PySpark transformations via AWS Glue (Silver), and materialises business-ready aggregates into Amazon Redshift and Athena (Gold).

## Architecture

```
S3 Raw (Bronze)
    └── AWS Glue Job: raw_to_bronze  →  S3 Parquet (Bronze)
            └── AWS Glue Job: bronze_to_silver  →  S3 Parquet (Silver)
                    └── AWS Glue Job: silver_to_gold  →  Redshift / Athena (Gold)
```

## Stack

| Layer | Technology |
|---|---|
| Storage | Amazon S3 (multi-layer Parquet) |
| ETL | AWS Glue (PySpark), Boto3 |
| Serving | Amazon Redshift, Amazon Athena |
| Orchestration | Apache Airflow |
| IaC | AWS CDK (Python) |
| Testing | pytest, moto |

## Quick Start

```bash
pip install -r requirements.txt
# Sample mode (no AWS creds required)
python scripts/run_pipeline.py --mode sample
# Live mode
python scripts/run_pipeline.py --mode live --env prod
```

## Folder Structure

```
aws-sales-lakehouse/
├── src/
│   ├── glue_jobs/       # PySpark ETL scripts deployed as Glue jobs
│   ├── redshift/        # DDL and load utilities for Redshift
│   └── athena/          # Athena query helpers and table definitions
├── config/              # Environment-specific settings
├── airflow/dags/        # Orchestration DAG
├── scripts/             # CLI entry points
└── tests/               # Unit and integration tests
```
