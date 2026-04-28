"""
Deploy Glue job scripts to S3 and register them with AWS Glue.
Usage:
    python scripts/deploy_glue_jobs.py --bucket my-bucket --role arn:aws:iam::123:role/GlueRole
"""

import sys
from pathlib import Path

import boto3
import click
from loguru import logger

ROOT = Path(__file__).resolve().parent.parent
GLUE_SCRIPTS = ROOT / "src" / "glue_jobs"

JOBS = {
    "raw_to_bronze": {
        "Description": "Raw CSV/JSON → validated Parquet (Bronze)",
        "WorkerType":  "G.1X",
        "NumberOfWorkers": 5,
    },
    "bronze_to_silver": {
        "Description": "Bronze Parquet → enriched Silver with revenue calcs",
        "WorkerType":  "G.2X",
        "NumberOfWorkers": 8,
    },
    "silver_to_gold": {
        "Description": "Silver aggregations → Gold KPIs in Redshift / Athena",
        "WorkerType":  "G.1X",
        "NumberOfWorkers": 5,
    },
}


@click.command()
@click.option("--bucket", required=True, help="S3 bucket for Glue scripts.")
@click.option("--role",   required=True, help="Glue IAM role ARN.")
@click.option("--region", default="eu-west-1")
@click.option("--prefix", default="glue-scripts/sales-lakehouse/")
@click.option("--dry-run", is_flag=True)
def deploy(bucket: str, role: str, region: str, prefix: str, dry_run: bool):
    s3    = boto3.client("s3",   region_name=region)
    glue  = boto3.client("glue", region_name=region)

    for job_name, config in JOBS.items():
        script_path = GLUE_SCRIPTS / f"{job_name}.py"
        if not script_path.exists():
            logger.warning(f"Script not found: {script_path}")
            continue

        s3_key = f"{prefix}{job_name}.py"
        if not dry_run:
            s3.upload_file(str(script_path), bucket, s3_key)
            logger.info(f"Uploaded s3://{bucket}/{s3_key}")
        else:
            logger.info(f"[DRY RUN] Would upload {script_path} → s3://{bucket}/{s3_key}")

        job_args = {
            "Name":        job_name,
            "Description": config["Description"],
            "Role":        role,
            "Command": {
                "Name":           "glueetl",
                "ScriptLocation": f"s3://{bucket}/{s3_key}",
                "PythonVersion":  "3",
            },
            "DefaultArguments": {
                "--job-language":          "python",
                "--enable-metrics":        "true",
                "--enable-continuous-cloudwatch-log": "true",
            },
            "GlueVersion":     "4.0",
            "WorkerType":      config["WorkerType"],
            "NumberOfWorkers": config["NumberOfWorkers"],
            "Timeout":         60,
        }

        if not dry_run:
            try:
                glue.create_job(**job_args)
                logger.info(f"Created Glue job: {job_name}")
            except glue.exceptions.AlreadyExistsException:
                glue.update_job(JobName=job_name, JobUpdate=job_args)
                logger.info(f"Updated Glue job: {job_name}")
        else:
            logger.info(f"[DRY RUN] Would create/update Glue job: {job_name}")

    logger.info("Deployment complete.")


if __name__ == "__main__":
    deploy()
