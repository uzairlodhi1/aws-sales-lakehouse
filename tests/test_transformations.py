"""Unit tests for aws-sales-lakehouse transformation logic."""

import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scripts.run_pipeline import (
    bronze_transform,
    generate_sample_data,
    gold_aggregate,
    silver_transform,
)


@pytest.fixture(scope="module")
def sample_df():
    return generate_sample_data(n=200)


@pytest.fixture(scope="module")
def bronze_df(sample_df):
    return bronze_transform(sample_df)


@pytest.fixture(scope="module")
def silver_df(bronze_df):
    return silver_transform(bronze_df)


class TestBronzeTransform:
    def test_no_duplicate_event_ids(self, bronze_df):
        assert bronze_df["event_id"].duplicated().sum() == 0

    def test_no_null_required_fields(self, bronze_df):
        for col in ["event_id", "order_id", "customer_id", "quantity", "unit_price"]:
            assert bronze_df[col].isna().sum() == 0

    def test_partition_columns_present(self, bronze_df):
        for col in ["year", "month", "day"]:
            assert col in bronze_df.columns

    def test_year_range_valid(self, bronze_df):
        assert bronze_df["year"].between(2020, 2030).all()


class TestSilverTransform:
    def test_net_revenue_calculated(self, silver_df):
        assert "net_revenue" in silver_df.columns
        assert (silver_df["net_revenue"] >= 0).all()

    def test_channel_normalised(self, silver_df):
        allowed = {"Online", "In-Store", "Mobile App"}
        unique  = set(silver_df["channel"].dropna().unique())
        assert unique.issubset(allowed)

    def test_gross_minus_discount_equals_net(self, silver_df):
        diff = (silver_df["gross_revenue"] - silver_df["discount_amount"] - silver_df["net_revenue"]).abs()
        assert (diff < 0.01).all()

    def test_weekend_flag_boolean(self, silver_df):
        assert silver_df["is_weekend"].dtype == bool


class TestGoldAggregate:
    def test_daily_kpis_have_required_cols(self, silver_df):
        gold = gold_aggregate(silver_df)
        for col in ["total_net_revenue", "order_count", "unique_customers"]:
            assert col in gold["daily_kpis"].columns

    def test_all_customers_in_clv(self, silver_df, bronze_df):
        gold = gold_aggregate(silver_df)
        assert set(gold["customer_lifetime"]["customer_id"]).issubset(
            set(bronze_df["customer_id"])
        )

    def test_product_revenue_positive(self, silver_df):
        gold = gold_aggregate(silver_df)
        assert (gold["product_performance"]["product_revenue"] >= 0).all()
