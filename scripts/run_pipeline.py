"""
CLI runner for aws-sales-lakehouse (sample mode — no AWS credentials needed).
Simulates the full Bronze → Silver → Gold pipeline locally with PySpark.

Usage:
    python scripts/run_pipeline.py --mode sample
    python scripts/run_pipeline.py --mode sample --output ./output
"""

import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

import click
import pandas as pd
from loguru import logger

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


def generate_sample_data(n: int = 5000) -> pd.DataFrame:
    random.seed(42)
    regions   = ["EU-West", "US-East", "US-West", "APAC", "LATAM"]
    channels  = ["web", "mobile", "store"]
    categories = ["Electronics", "Apparel", "Home", "Sports", "Beauty"]

    rows = []
    base = datetime(2024, 1, 1)
    for i in range(n):
        ts = base + timedelta(days=random.randint(0, 364), hours=random.randint(0, 23))
        rows.append({
            "event_id":        f"EVT-{i:06d}",
            "order_id":        f"ORD-{random.randint(1, 3000):05d}",
            "customer_id":     f"C-{random.randint(1, 1000):04d}",
            "product_id":      f"P-{random.randint(1, 200):03d}",
            "category":        random.choice(categories),
            "region":          random.choice(regions),
            "quantity":        random.randint(1, 10),
            "unit_price":      round(random.uniform(5, 500), 2),
            "discount_pct":    round(random.uniform(0, 30), 2),
            "channel":         random.choice(channels),
            "event_timestamp": ts,
            "ingested_at":     ts + timedelta(minutes=random.randint(1, 60)),
        })
    return pd.DataFrame(rows)


def bronze_transform(df: pd.DataFrame) -> pd.DataFrame:
    df = df.drop_duplicates(subset=["event_id"])
    df = df.dropna(subset=["event_id", "order_id", "customer_id", "quantity", "unit_price"])
    df["year"]  = df["event_timestamp"].dt.year
    df["month"] = df["event_timestamp"].dt.month
    df["day"]   = df["event_timestamp"].dt.day
    return df


def silver_transform(df: pd.DataFrame) -> pd.DataFrame:
    df["gross_revenue"]  = df["quantity"] * df["unit_price"]
    df["discount_amount"] = df["gross_revenue"] * (df["discount_pct"] / 100)
    df["net_revenue"]    = df["gross_revenue"] - df["discount_amount"]
    df["order_date"]     = df["event_timestamp"].dt.date
    df["quarter"]        = df["event_timestamp"].dt.quarter
    df["is_weekend"]     = df["event_timestamp"].dt.dayofweek >= 5
    channel_map = {"web": "Online", "online": "Online", "store": "In-Store",
                   "retail": "In-Store", "mobile": "Mobile App", "app": "Mobile App"}
    df["channel"] = df["channel"].str.lower().map(channel_map).fillna(df["channel"])
    return df


def gold_aggregate(df: pd.DataFrame) -> dict:
    daily = (
        df.groupby(["order_date", "region", "channel"])
          .agg(
              total_net_revenue=("net_revenue", "sum"),
              total_units_sold=("quantity", "sum"),
              order_count=("order_id", "nunique"),
              unique_customers=("customer_id", "nunique"),
          )
          .reset_index()
    )
    product = (
        df.groupby(["product_id", "category"])
          .agg(
              product_revenue=("net_revenue", "sum"),
              units_sold=("quantity", "sum"),
          )
          .reset_index()
          .sort_values("product_revenue", ascending=False)
    )
    clv = (
        df.groupby("customer_id")
          .agg(
              lifetime_value=("net_revenue", "sum"),
              total_orders=("order_id", "nunique"),
          )
          .reset_index()
    )
    return {"daily_kpis": daily, "product_performance": product, "customer_lifetime": clv}


@click.command()
@click.option("--mode", type=click.Choice(["sample", "live"]), default="sample")
@click.option("--rows", default=5000, help="Number of sample rows to generate.")
@click.option("--output", default=str(ROOT / "output"), help="Local output directory.")
def main(mode: str, rows: int, output: str):
    """Run the sales lakehouse pipeline in sample mode."""
    logger.remove()
    logger.add(sys.stdout, level="INFO", colorize=True,
               format="<green>{time:HH:mm:ss}</green> | <level>{level:<8}</level> | {message}")

    out = Path(output)
    out.mkdir(parents=True, exist_ok=True)

    if mode == "live":
        logger.error("Live mode requires AWS credentials — use --mode sample for local demo.")
        sys.exit(1)

    logger.info(f"Generating {rows:,} sample sales events...")
    raw_df = generate_sample_data(rows)
    logger.info(f"Raw rows: {len(raw_df):,}")

    bronze = bronze_transform(raw_df)
    logger.info(f"Bronze rows after dedup/validation: {len(bronze):,}")

    silver = silver_transform(bronze)
    total_rev = silver["net_revenue"].sum()
    logger.info(f"Silver rows: {len(silver):,}  |  Total net revenue: ${total_rev:,.2f}")

    gold = gold_aggregate(silver)
    logger.info(f"Gold — daily KPI rows: {len(gold['daily_kpis']):,}  "
                f"| products: {len(gold['product_performance']):,}  "
                f"| customers: {len(gold['customer_lifetime']):,}")

    for name, df in gold.items():
        path = out / f"{name}.csv"
        df.to_csv(path, index=False)
        logger.info(f"Saved: {path}")

    logger.info("Pipeline complete.")


if __name__ == "__main__":
    main()
