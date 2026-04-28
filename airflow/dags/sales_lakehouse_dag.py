"""
Airflow DAG: sales_lakehouse_pipeline
Orchestrates the three-stage Glue ETL pipeline on a daily schedule.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email_on_failure": True,
    "email":            ["data-alerts@company.com"],
    "retries":          2,
    "retry_delay":      timedelta(minutes=10),
}

BUCKET = "sales-lakehouse-data"

with DAG(
    dag_id="sales_lakehouse_pipeline",
    default_args=DEFAULT_ARGS,
    description="Daily S3 -> Bronze -> Silver -> Gold ETL pipeline",
    schedule_interval="0 4 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "sales", "aws-glue"],
) as dag:

    # ── 1. Wait for upstream raw data drop ──────────────────────────────────
    wait_for_raw = S3KeySensor(
        task_id="wait_for_raw_data",
        bucket_name=BUCKET,
        bucket_key="raw/sales_events/{{ ds_nodash }}/_SUCCESS",
        aws_conn_id="aws_default",
        timeout=3600,
        poke_interval=120,
        mode="reschedule",
    )

    # ── 2. Raw → Bronze ──────────────────────────────────────────────────────
    raw_to_bronze = GlueJobOperator(
        task_id="raw_to_bronze",
        job_name="raw_to_bronze",
        script_args={
            "--SOURCE_PATH": f"s3://{BUCKET}/raw/sales_events/{{{{ ds_nodash }}}}/",
            "--DEST_PATH":   f"s3://{BUCKET}/bronze/sales_events/",
        },
        aws_conn_id="aws_default",
        region_name="eu-west-1",
        iam_role_name="GlueServiceRole",
        create_job_kwargs={
            "GlueVersion": "4.0",
            "WorkerType": "G.1X",
            "NumberOfWorkers": 5,
        },
    )

    # ── 3. Bronze → Silver ───────────────────────────────────────────────────
    bronze_to_silver = GlueJobOperator(
        task_id="bronze_to_silver",
        job_name="bronze_to_silver",
        script_args={
            "--SOURCE_PATH": f"s3://{BUCKET}/bronze/sales_events/",
            "--DEST_PATH":   f"s3://{BUCKET}/silver/sales_events/",
        },
        aws_conn_id="aws_default",
        region_name="eu-west-1",
        iam_role_name="GlueServiceRole",
        create_job_kwargs={
            "GlueVersion": "4.0",
            "WorkerType": "G.2X",
            "NumberOfWorkers": 8,
        },
    )

    # ── 4. Silver → Gold ─────────────────────────────────────────────────────
    silver_to_gold = GlueJobOperator(
        task_id="silver_to_gold",
        job_name="silver_to_gold",
        script_args={
            "--SOURCE_PATH": f"s3://{BUCKET}/silver/sales_events/",
            "--GOLD_PATH":   f"s3://{BUCKET}/gold/",
            "--TEMP_DIR":    f"s3://{BUCKET}/redshift-tmp/",
        },
        aws_conn_id="aws_default",
        region_name="eu-west-1",
        iam_role_name="GlueServiceRole",
        create_job_kwargs={
            "GlueVersion": "4.0",
            "WorkerType": "G.1X",
            "NumberOfWorkers": 5,
        },
    )

    # ── 5. Verify gold output ────────────────────────────────────────────────
    def verify_gold_output(**ctx):
        import boto3
        s3  = boto3.client("s3")
        ds  = ctx["ds_nodash"]
        for prefix in ["gold/daily_regional_kpis/", "gold/product_performance/", "gold/customer_lifetime/"]:
            resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, MaxKeys=1)
            if resp.get("KeyCount", 0) == 0:
                raise ValueError(f"Gold output missing for prefix: {prefix}")
        print("Gold output verified.")

    verify_gold = PythonOperator(
        task_id="verify_gold_output",
        python_callable=verify_gold_output,
    )

    wait_for_raw >> raw_to_bronze >> bronze_to_silver >> silver_to_gold >> verify_gold
