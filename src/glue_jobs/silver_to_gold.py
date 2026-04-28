"""
AWS Glue Job: silver_to_gold.py
Builds Gold-layer aggregates: daily regional sales KPIs, product performance,
customer lifetime metrics. Loads results into Redshift and exposes via Athena.
"""

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_daily_regional_kpis(df: DataFrame) -> DataFrame:
    """Aggregate daily sales KPIs per region and channel."""
    return (
        df.groupBy("order_date", "region", "channel", "quarter")
          .agg(
              F.sum("net_revenue").alias("total_net_revenue"),
              F.sum("gross_revenue").alias("total_gross_revenue"),
              F.sum("discount_amount").alias("total_discount"),
              F.sum("quantity").alias("total_units_sold"),
              F.countDistinct("order_id").alias("order_count"),
              F.countDistinct("customer_id").alias("unique_customers"),
              F.avg("net_revenue").alias("avg_order_value"),
              F.avg("discount_pct").alias("avg_discount_pct"),
          )
          .withColumn("revenue_per_customer",
                      F.col("total_net_revenue") / F.col("unique_customers"))
          .withColumn("gold_created_at", F.current_timestamp())
    )


def build_product_performance(df: DataFrame) -> DataFrame:
    """Product-level performance aggregates."""
    return (
        df.groupBy("product_id", "category", "order_date")
          .agg(
              F.sum("net_revenue").alias("product_revenue"),
              F.sum("quantity").alias("units_sold"),
              F.countDistinct("order_id").alias("order_count"),
              F.avg("unit_price").alias("avg_unit_price"),
              F.avg("discount_pct").alias("avg_discount_pct"),
          )
          .withColumn("revenue_per_unit",
                      F.col("product_revenue") / F.col("units_sold"))
          .withColumn("gold_created_at", F.current_timestamp())
    )


def build_customer_lifetime(df: DataFrame) -> DataFrame:
    """Customer lifetime value and purchase frequency metrics."""
    return (
        df.groupBy("customer_id", "region")
          .agg(
              F.sum("net_revenue").alias("lifetime_value"),
              F.countDistinct("order_id").alias("total_orders"),
              F.sum("quantity").alias("total_units"),
              F.min("order_date").alias("first_purchase_date"),
              F.max("order_date").alias("last_purchase_date"),
              F.countDistinct("channel").alias("channels_used"),
          )
          .withColumn(
              "days_active",
              F.datediff(F.col("last_purchase_date"), F.col("first_purchase_date")),
          )
          .withColumn(
              "avg_order_value",
              F.col("lifetime_value") / F.col("total_orders"),
          )
          .withColumn("gold_created_at", F.current_timestamp())
    )


def write_to_redshift(df: DataFrame, table: str, redshift_url: str,
                      iam_role: str, tmp_dir: str) -> None:
    """Write a DataFrame to Redshift via COPY command."""
    (
        df.write
          .format("io.github.spark_redshift_utils.spark-redshift")
          .option("url", redshift_url)
          .option("dbtable", table)
          .option("tempdir", tmp_dir)
          .option("aws_iam_role", iam_role)
          .mode("overwrite")
          .save()
    )
    print(f"  Loaded {df.count():,} rows into Redshift table: {table}")


def run(sc: SparkContext, args: dict) -> None:
    glue_ctx = GlueContext(sc)
    spark    = glue_ctx.spark_session
    job      = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)

    src_path     = args.get("SOURCE_PATH",  "s3://sales-lakehouse-data/silver/sales_events/")
    gold_path    = args.get("GOLD_PATH",    "s3://sales-lakehouse-data/gold/")
    redshift_url = args.get("REDSHIFT_URL", "")
    iam_role     = args.get("IAM_ROLE",     "")
    tmp_dir      = args.get("TEMP_DIR",     "s3://sales-lakehouse-data/redshift-tmp/")

    print(f"[silver_to_gold] Reading silver: {src_path}")
    df = spark.read.parquet(src_path)
    print(f"[silver_to_gold] Input: {df.count():,} rows")

    # Build gold tables
    daily_kpis   = build_daily_regional_kpis(df)
    product_perf = build_product_performance(df)
    clt          = build_customer_lifetime(df)

    # Write Parquet (Athena queryable)
    for name, gdf, parts in [
        ("daily_regional_kpis",   daily_kpis,   ["order_date"]),
        ("product_performance",   product_perf, ["order_date"]),
        ("customer_lifetime",     clt,          []),
    ]:
        path = f"{gold_path}{name}/"
        print(f"  Writing gold/{name}...")
        w = gdf.write.mode("overwrite")
        if parts:
            w = w.partitionBy(*parts)
        w.parquet(path)

    # Load into Redshift if URL provided
    if redshift_url:
        for name, gdf, tbl in [
            ("daily_regional_kpis", daily_kpis,   "gold.daily_regional_kpis"),
            ("product_performance", product_perf,  "gold.product_performance"),
            ("customer_lifetime",   clt,           "gold.customer_lifetime"),
        ]:
            try:
                write_to_redshift(gdf, tbl, redshift_url, iam_role, tmp_dir)
            except Exception as exc:
                print(f"  WARN: Redshift load for {tbl} skipped: {exc}")

    print("[silver_to_gold] Done.")
    job.commit()


if __name__ == "__main__":
    args = getResolvedOptions(
        sys.argv,
        ["JOB_NAME", "SOURCE_PATH", "GOLD_PATH", "REDSHIFT_URL", "IAM_ROLE", "TEMP_DIR"],
    )
    sc = SparkContext()
    sc.setLogLevel("WARN")
    run(sc, args)
