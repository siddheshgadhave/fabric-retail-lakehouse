-- =====================================================================================
-- Views for the Lakehouse SQL analytics endpoint (T-SQL) — a friendly, governed layer
-- on top of the Gold star schema for analysts who prefer SQL over the semantic model.
-- Run against the lakehouse's SQL analytics endpoint (or a Warehouse with cross-database
-- references to the lakehouse).
-- =====================================================================================

-- Sales at order-line grain, enriched with all dimension attributes (cancelled orders excluded)
CREATE OR ALTER VIEW gold.vw_sales_enriched AS
SELECT
    f.order_item_id,
    f.order_id,
    f.order_date,
    d.year,
    d.fiscal_year,
    d.fiscal_quarter,
    d.year_month,
    d.day_name,
    d.is_weekend,
    c.customer_id,
    c.segment            AS customer_segment,
    c.city               AS customer_city,
    p.product_id,
    p.product_name,
    p.category,
    p.subcategory,
    p.brand,
    s.store_name,
    s.region,
    f.channel,
    f.payment_method,
    f.order_status,
    f.quantity,
    f.gross_amount,
    f.discount_amount,
    f.net_amount,
    f.cost_amount,
    f.gross_margin,
    f.is_returned
FROM gold.fact_sales   AS f
JOIN gold.dim_date     AS d ON d.date_key    = f.date_key
JOIN gold.dim_customer AS c ON c.customer_sk = f.customer_sk
JOIN gold.dim_product  AS p ON p.product_sk  = f.product_sk
JOIN gold.dim_store    AS s ON s.store_sk    = f.store_sk
WHERE f.is_cancelled = 0;
GO

-- Monthly KPI summary
CREATE OR ALTER VIEW gold.vw_monthly_kpis AS
SELECT
    year_month,
    fiscal_year,
    COUNT(DISTINCT order_id)                                   AS orders,
    SUM(quantity)                                              AS units,
    SUM(net_amount)                                            AS net_sales,
    SUM(gross_margin)                                          AS gross_margin,
    CAST(SUM(gross_margin) * 100.0 / NULLIF(SUM(net_amount), 0) AS DECIMAL(6,2)) AS margin_pct,
    CAST(SUM(net_amount) / NULLIF(COUNT(DISTINCT order_id), 0) AS DECIMAL(12,2)) AS avg_order_value
FROM gold.vw_sales_enriched
GROUP BY year_month, fiscal_year;
GO

-- Data-quality scorecard from the ops tables (latest run per check)
CREATE OR ALTER VIEW gold.vw_dq_latest AS
SELECT r.stage, r.entity, r.check_name, r.severity, r.metric, r.threshold, r.passed, r.run_ts
FROM ops.dq_results AS r
JOIN (SELECT check_name, MAX(run_ts) AS max_ts FROM ops.dq_results GROUP BY check_name) AS m
  ON m.check_name = r.check_name AND m.max_ts = r.run_ts;
GO
