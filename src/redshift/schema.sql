-- Redshift Gold Layer DDL
-- Run once during cluster initialisation

CREATE SCHEMA IF NOT EXISTS gold;

-- Daily regional KPIs
CREATE TABLE IF NOT EXISTS gold.daily_regional_kpis (
    order_date          DATE         NOT NULL,
    region              VARCHAR(100) NOT NULL,
    channel             VARCHAR(50),
    quarter             SMALLINT,
    total_net_revenue   DECIMAL(18,2),
    total_gross_revenue DECIMAL(18,2),
    total_discount      DECIMAL(18,2),
    total_units_sold    BIGINT,
    order_count         BIGINT,
    unique_customers    BIGINT,
    avg_order_value     DECIMAL(14,2),
    avg_discount_pct    DECIMAL(6,2),
    revenue_per_customer DECIMAL(14,2),
    gold_created_at     TIMESTAMP DEFAULT GETDATE()
)
DISTSTYLE KEY
DISTKEY (order_date)
SORTKEY (order_date, region);

-- Product performance
CREATE TABLE IF NOT EXISTS gold.product_performance (
    product_id        VARCHAR(50)  NOT NULL,
    category          VARCHAR(100),
    order_date        DATE         NOT NULL,
    product_revenue   DECIMAL(18,2),
    units_sold        BIGINT,
    order_count       BIGINT,
    avg_unit_price    DECIMAL(12,2),
    avg_discount_pct  DECIMAL(6,2),
    revenue_per_unit  DECIMAL(12,2),
    gold_created_at   TIMESTAMP DEFAULT GETDATE()
)
DISTSTYLE KEY
DISTKEY (product_id)
SORTKEY (order_date, product_id);

-- Customer lifetime value
CREATE TABLE IF NOT EXISTS gold.customer_lifetime (
    customer_id          VARCHAR(50)  NOT NULL,
    region               VARCHAR(100),
    lifetime_value       DECIMAL(18,2),
    total_orders         BIGINT,
    total_units          BIGINT,
    first_purchase_date  DATE,
    last_purchase_date   DATE,
    channels_used        SMALLINT,
    days_active          INTEGER,
    avg_order_value      DECIMAL(14,2),
    gold_created_at      TIMESTAMP DEFAULT GETDATE()
)
DISTSTYLE KEY
DISTKEY (customer_id)
SORTKEY (customer_id);

-- Grants
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO GROUP analysts;
