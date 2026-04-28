"""
AWS Glue Job: raw_to_bronze.py
Reads raw CSV/JSON sales events from S3, validates schema,
deduplicates, and writes Parquet (Bronze layer) partitioned by year/month/day.

Deploy:
    aws glue create-job --name raw_to_bronze --role GlueServiceRole \
        --command '{"Name":"glueetl","ScriptLocation":"s3://bucket/scripts/raw_to_bronze.py"}'
"""

import sys
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType, StructField, StructType, TimestampType,
)

# ---------------------------------------------------------------------------
# Schema definition for raw sales events
# ---------------------------------------------------------------------------

RAW_SCHEMA = StructType([
    StructField("event_id",        StringType(),  True),
    StructField("order_id",        StringType(),  True),
    StructField("customer_id",     StringType(),  True),
    StructField("product_id",      StringType(),  True),
    StructField("category",        StringType(),  True),
    StructField("region",          StringType(),  True),
    StructField("quantity",        IntegerType(), True),
    StructField("unit_price",      DecimalType(12, 2), True),
    StructField("discount_pct",    DecimalType(5, 2),  True),
    StructField("channel",         StringType(),  True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("ingested_at",     TimestampType(), True),
])

REQUIRED_COLUMNS = ["event_id", "order_id", "customer_id", "product_id",
                     "quantity", "unit_price", "event_timestamp"]


def validate_schema(df: DataFrame) -> DataFrame:
    """Cast raw columns to expected types and drop unrecognised extras."""
    existing = set(df.columns)
    for field in RAW_SCHEMA:
        if field.name not in existing:
            df = df.withColumn(field.name, F.lit(None).cast(field.dataType))
        else:
            df = df.withColumn(field.name, F.col(field.name).cast(field.dataType))
    return df.select([f.name for f in RAW_SCHEMA])


def deduplicate(df: DataFrame) -> DataFrame:
    """Keep the latest record per event_id."""
    from pyspark.sql.window import Window
    w = Window.partitionBy("event_id").orderBy(F.col("ingested_at").desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
          .filter(F.col("_rn") == 1)
          .drop("_rn")
    )


def add_partition_cols(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("year",  F.year("event_timestamp"))
          .withColumn("month", F.month("event_timestamp"))
          .withColumn("day",   F.dayofmonth("event_timestamp"))
    )


def filter_nulls(df: DataFrame) -> DataFrame:
    condition = F.lit(True)
    for col in REQUIRED_COLUMNS:
        condition = condition & F.col(col).isNotNull()
    total = df.count()
    clean = df.filter(condition)
    dropped = total - clean.count()
    if dropped > 0:
        print(f"[raw_to_bronze] Dropped {dropped:,} rows with null required fields.")
    return clean


def run(sc: SparkContext, args: dict) -> None:
    glue_ctx = GlueContext(sc)
    spark    = glue_ctx.spark_session
    job      = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)

    src_path = args.get("SOURCE_PATH",
        "s3://sales-lakehouse-data/raw/sales_events/")
    dst_path = args.get("DEST_PATH",
        "s3://sales-lakehouse-data/bronze/sales_events/")

    print(f"[raw_to_bronze] Reading from: {src_path}")
    raw_df = (
        spark.read
             .option("header", "true")
             .option("inferSchema", "false")
             .csv(src_path)
    )
    print(f"[raw_to_bronze] Raw record count: {raw_df.count():,}")

    bronze_df = (
        raw_df
        .transform(validate_schema)
        .transform(filter_nulls)
        .transform(deduplicate)
        .transform(add_partition_cols)
    )

    print(f"[raw_to_bronze] Writing {bronze_df.count():,} records to bronze...")
    (
        bronze_df.write
                 .mode("append")
                 .partitionBy("year", "month", "day")
                 .parquet(dst_path)
    )
    print("[raw_to_bronze] Done.")
    job.commit()


if __name__ == "__main__":
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "DEST_PATH"])
    sc   = SparkContext()
    sc.setLogLevel("WARN")
    run(sc, args)
