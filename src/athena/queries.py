"""Athena query helpers for the Gold layer."""

import boto3
import time
from typing import Any


class AthenaClient:
    """Thin wrapper around boto3 Athena with polling and result fetch."""

    POLL_INTERVAL = 2  # seconds

    def __init__(self, workgroup: str = "sales_lakehouse",
                 output_location: str = "s3://sales-lakehouse-data/athena-results/",
                 region: str = "eu-west-1"):
        self.client          = boto3.client("athena", region_name=region)
        self.workgroup       = workgroup
        self.output_location = output_location

    def run_query(self, sql: str, database: str = "sales_lakehouse") -> list[dict]:
        """Execute SQL and return results as a list of dicts."""
        response = self.client.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": database},
            ResultConfiguration={"OutputLocation": self.output_location},
            WorkGroup=self.workgroup,
        )
        execution_id = response["QueryExecutionId"]
        self._wait(execution_id)
        return self._fetch_results(execution_id)

    def _wait(self, execution_id: str) -> None:
        while True:
            result = self.client.get_query_execution(
                QueryExecutionId=execution_id
            )
            state = result["QueryExecution"]["Status"]["State"]
            if state in ("SUCCEEDED",):
                return
            if state in ("FAILED", "CANCELLED"):
                reason = result["QueryExecution"]["Status"].get(
                    "StateChangeReason", "unknown"
                )
                raise RuntimeError(f"Athena query {state}: {reason}")
            time.sleep(self.POLL_INTERVAL)

    def _fetch_results(self, execution_id: str) -> list[dict]:
        paginator = self.client.get_paginator("get_query_results")
        rows: list[dict] = []
        headers: list[str] = []
        for page in paginator.paginate(QueryExecutionId=execution_id):
            result_rows = page["ResultSet"]["Rows"]
            if not headers and result_rows:
                headers = [c["VarCharValue"] for c in result_rows[0]["Data"]]
                result_rows = result_rows[1:]
            for row in result_rows:
                rows.append({
                    h: col.get("VarCharValue", "")
                    for h, col in zip(headers, row["Data"])
                })
        return rows


# --- Pre-built analytical queries ---

TOP_REGIONS_SQL = """
SELECT
    region,
    SUM(total_net_revenue)  AS revenue,
    SUM(order_count)        AS orders,
    SUM(unique_customers)   AS customers
FROM gold.daily_regional_kpis
WHERE order_date >= DATE_ADD('day', -30, CURRENT_DATE)
GROUP BY 1
ORDER BY revenue DESC
LIMIT 10
"""

PRODUCT_RANKING_SQL = """
SELECT
    product_id,
    category,
    SUM(product_revenue) AS revenue,
    SUM(units_sold)      AS units,
    AVG(avg_discount_pct) AS avg_discount
FROM gold.product_performance
WHERE order_date >= DATE_ADD('day', -30, CURRENT_DATE)
GROUP BY 1, 2
ORDER BY revenue DESC
LIMIT 20
"""

REVENUE_TREND_SQL = """
SELECT
    order_date,
    SUM(total_net_revenue) AS daily_revenue,
    SUM(order_count)       AS daily_orders
FROM gold.daily_regional_kpis
WHERE order_date >= DATE_ADD('day', -90, CURRENT_DATE)
GROUP BY 1
ORDER BY 1
"""
