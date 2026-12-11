-- Reporting views for Metabase (idempotent: CREATE OR REPLACE on every DAG run)

-- Headline KPIs (one row)
CREATE OR REPLACE VIEW vw_kpi_summary AS
SELECT
    ROUND(SUM(net_amount), 2)                         AS total_revenue,
    COUNT(*)                                          AS total_orders,
    ROUND(SUM(net_amount) / NULLIF(COUNT(*), 0), 2)   AS avg_order_value,
    COUNT(DISTINCT customer_id)                       AS unique_customers,
    SUM(quantity)                                     AS units_sold,
    ROUND(SUM(gross_amount - net_amount), 2)          AS total_discount_given
FROM sales;

-- Daily trend
CREATE OR REPLACE VIEW vw_daily_sales AS
SELECT
    order_day,
    COUNT(*)                                          AS orders,
    SUM(quantity)                                     AS units_sold,
    ROUND(SUM(net_amount), 2)                         AS revenue,
    ROUND(SUM(net_amount) / NULLIF(COUNT(*), 0), 2)   AS avg_order_value
FROM sales
GROUP BY order_day;

-- Monthly trend
CREATE OR REPLACE VIEW vw_monthly_sales AS
SELECT
    DATE_TRUNC('month', order_day)::date              AS month,
    COUNT(*)                                          AS orders,
    ROUND(SUM(net_amount), 2)                         AS revenue
FROM sales
GROUP BY 1;

-- Category performance
CREATE OR REPLACE VIEW vw_sales_by_category AS
SELECT
    category,
    COUNT(*)                                          AS orders,
    SUM(quantity)                                     AS units_sold,
    ROUND(SUM(net_amount), 2)                         AS revenue
FROM sales
GROUP BY category;

-- Region x channel performance
CREATE OR REPLACE VIEW vw_sales_by_region_channel AS
SELECT
    region,
    channel,
    COUNT(*)                                          AS orders,
    ROUND(SUM(net_amount), 2)                         AS revenue
FROM sales
GROUP BY region, channel;

-- Product performance
CREATE OR REPLACE VIEW vw_product_performance AS
SELECT
    product,
    category,
    COUNT(*)                                          AS orders,
    SUM(quantity)                                     AS units_sold,
    ROUND(SUM(net_amount), 2)                         AS revenue
FROM sales
GROUP BY product, category;

-- Payment method mix
CREATE OR REPLACE VIEW vw_payment_mix AS
SELECT
    payment_method,
    COUNT(*)                                          AS orders,
    ROUND(SUM(net_amount), 2)                         AS revenue
FROM sales
GROUP BY payment_method;

-- Pipeline data quality (one row per ingested file)
CREATE OR REPLACE VIEW vw_data_quality AS
SELECT
    file_name,
    processed_at,
    rows_raw,
    rows_duplicate,
    rows_rejected,
    rows_loaded,
    ROUND(100.0 * rows_rejected / NULLIF(rows_raw, 0), 2)   AS reject_rate_pct
FROM etl_file_log;
