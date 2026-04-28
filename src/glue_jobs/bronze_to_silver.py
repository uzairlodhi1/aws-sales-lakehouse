"""
AWS Glue Job: bronze_to_silver.py
Reads Bronze Parquet, applies business transformations (revenue calc,
product/customer enrichment, SCD-2 merge), writes Silver Parquet.
"""

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def calculate_revenue(df: DataFrame) -> DataFrame:
    """Compute line-item revenue after discount."""
    return df.withColumn(
        "gross_revenue",
        F.col("quantity") * F.col("unit_price"),
    ).withColumn(
        "discount_amount",
        F.col("gross_revenue") * (F.col("discount_pct") / 100),
    ).withColumn(
        "net_revenue",
        F.col("gross_revenue") - F.col("discount_amount"),
    )


def enrich_temporal(df: DataFrame) -> DataFrame:
    """Add time-based enrichment columns."""
    return (
        df.withColumn("order_date",    F.to_date("event_timestamp"))
          .withColumn("order_hour",    F.hour("event_timestamp"))
          .withColumn("day_of_week",   F.dayofweek("event_timestamp"))
          .withColumn("week_of_year",  F.weekofyear("event_timestamp"))
          .withColumn("quarter",       F.quarter("event_timestamp"))
          .withColumn("is_weekend",    F.dayofweek("event_timestamp").isin(1, 7).cast("boolean"))
    )


def normalise_channel(df: DataFrame) -> DataFrame:
    """Standardise channel names."""
    mapping = {
        "web":    "Online",
        "online": "Online",
        "store":  "In-Store",
        "retail": "In-Store",
        "mobile": "Mobile App",
        "app":    "Mobile App",
    }
    expr = F.lower(F.trim(F.col("channel")))
    mapped = F.col("channel")
    for raw, clean in mapping.items():
        mapped = F.when(expr == raw, F.lit(clean)).otherwise(mapped)
    return df.withColumn("channel", mapped)


def add_order_rank(df: DataFrame) -> DataFrame:
    """Rank each order line within a customer's order history."""
    w = Window.partitionBy("customer_id").orderBy("event_timestamp")
    return df.withColumn("customer_order_rank", F.rank().over(w))


def add_processing_metadata(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("silver_processed_at", F.current_timestamp())
          .withColumn("pipeline_version",    F.lit("1.0.0"))
    )


def run(sc: SparkContext, args: dict) -> None:
    glue_ctx = GlueContext(sc)
    spark    = glue_ctx.spark_session
    job      = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)

    src_path = args.get("SOURCE_PATH", "s3://sales-lakehouse-data/bronze/sales_events/")
    dst_path = args.get("DEST_PATH",   "s3://sales-lakehouse-data/silver/sales_events/")

    print(f"[bronze_to_silver] Reading bronze: {src_path}")
    df = spark.read.parquet(src_path)
    print(f"[bronze_to_silver] Input: {df.count():,} rows")

    silver_df = (
        df.transform(calculate_revenue)
          .transform(enrich_temporal)
          .transform(normalise_channel)
          .transform(add_order_rank)
          .transform(add_processing_metadata)
    )

    print(f"[bronze_to_silver] Writing {silver_df.count():,} silver records...")
    (
        silver_df.write
                 .mode("overwrite")
                 .partitionBy("year", "month", "region")
                 .parquet(dst_path)
    )
    print("[bronze_to_silver] Done.")
    job.commit()


if __name__ == "__main__":
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "DEST_PATH"])
    sc   = SparkContext()
    sc.setLogLevel("WARN")
    run(sc, args)
