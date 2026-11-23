-- =====================================================================================
-- Analytical queries on the Gold layer — each one demonstrates a pattern interviewers like:
-- window functions, CTEs, cohort logic, running totals, gaps & islands, SCD2 as-of analysis.
-- Dialect: T-SQL (Fabric SQL analytics endpoint). Source: gold.vw_sales_enriched.
-- =====================================================================================

-- 1) Top 3 products per category by net sales (ROW_NUMBER inside a CTE) ----------------------
WITH ranked AS (
    SELECT category, product_name,
           SUM(net_amount) AS net_sales,
           ROW_NUMBER() OVER (PARTITION BY category ORDER BY SUM(net_amount) DESC) AS rn
    FROM gold.vw_sales_enriched
    GROUP BY category, product_name
)
SELECT category, product_name, net_sales
FROM ranked
WHERE rn <= 3
ORDER BY category, rn;

-- 2) Month-over-month growth with LAG -------------------------------------------------------
WITH m AS (
    SELECT year_month, SUM(net_amount) AS net_sales
    FROM gold.vw_sales_enriched
    GROUP BY year_month
)
SELECT year_month, net_sales,
       LAG(net_sales) OVER (ORDER BY year_month)                              AS prev_month,
       CAST((net_sales - LAG(net_sales) OVER (ORDER BY year_month)) * 100.0
            / NULLIF(LAG(net_sales) OVER (ORDER BY year_month), 0) AS DECIMAL(8,2)) AS mom_growth_pct
FROM m
ORDER BY year_month;

-- 3) Running total and 7-day moving average of daily sales --------------------------------------
WITH daily AS (
    SELECT order_date, SUM(net_amount) AS net_sales
    FROM gold.vw_sales_enriched
    GROUP BY order_date
)
SELECT order_date, net_sales,
       SUM(net_sales) OVER (ORDER BY order_date ROWS UNBOUNDED PRECEDING)          AS running_total,
       AVG(net_sales) OVER (ORDER BY order_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS moving_avg_7d
FROM daily
ORDER BY order_date;

-- 4) Customer cohort retention: share of each first-order month that ordered again N months later -----
WITH first_order AS (
    SELECT customer_id, MIN(order_date) AS first_date
    FROM gold.vw_sales_enriched
    GROUP BY customer_id
),
activity AS (
    SELECT DISTINCT e.customer_id,
           DATEFROMPARTS(YEAR(f.first_date), MONTH(f.first_date), 1)  AS cohort_month,
           DATEDIFF(MONTH, f.first_date, e.order_date)                AS months_since_first
    FROM gold.vw_sales_enriched e
    JOIN first_order f ON f.customer_id = e.customer_id
)
SELECT cohort_month, months_since_first,
       COUNT(DISTINCT customer_id) AS active_customers,
       CAST(COUNT(DISTINCT customer_id) * 100.0 /
            MAX(COUNT(DISTINCT customer_id)) OVER (PARTITION BY cohort_month) AS DECIMAL(6,2)) AS retention_pct
FROM activity
GROUP BY cohort_month, months_since_first
ORDER BY cohort_month, months_since_first;

-- 5) Pareto: which products make up 80 % of revenue? ----------------------------------------------
WITH p AS (
    SELECT product_name, SUM(net_amount) AS net_sales
    FROM gold.vw_sales_enriched
    GROUP BY product_name
),
c AS (
    SELECT product_name, net_sales,
           SUM(net_sales) OVER (ORDER BY net_sales DESC ROWS UNBOUNDED PRECEDING) * 1.0
             / SUM(net_sales) OVER () AS cum_share
    FROM p
)
SELECT product_name, net_sales, CAST(cum_share * 100 AS DECIMAL(6,2)) AS cumulative_pct
FROM c
WHERE cum_share <= 0.80
ORDER BY net_sales DESC;

-- 6) SCD2 as-of analysis: how many customers changed segment, and where did they move? ----------------
WITH v AS (
    SELECT customer_id, segment, valid_from,
           LAG(segment) OVER (PARTITION BY customer_id ORDER BY valid_from) AS prev_segment
    FROM gold.dim_customer
    WHERE customer_sk <> -1
)
SELECT prev_segment, segment AS new_segment, COUNT(*) AS customers
FROM v
WHERE prev_segment IS NOT NULL AND prev_segment <> segment
GROUP BY prev_segment, segment
ORDER BY customers DESC;

-- 7) Basket analysis: products most often bought together (self-join on order) ------------------------
SELECT TOP 20
       a.product_name AS product_a,
       b.product_name AS product_b,
       COUNT(DISTINCT a.order_id) AS orders_together
FROM gold.vw_sales_enriched a
JOIN gold.vw_sales_enriched b
  ON a.order_id = b.order_id AND a.product_id < b.product_id
GROUP BY a.product_name, b.product_name
ORDER BY orders_together DESC;

-- 8) Return rate by category and channel ----------------------------------------------------------------
SELECT category, channel,
       COUNT(*)                                                           AS lines,
       SUM(CASE WHEN is_returned = 1 THEN 1 ELSE 0 END)                   AS returned_lines,
       CAST(SUM(CASE WHEN is_returned = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS DECIMAL(6,2)) AS return_rate_pct
FROM gold.vw_sales_enriched
GROUP BY category, channel
ORDER BY return_rate_pct DESC;

-- 9) Longest streak of consecutive order days per customer (gaps & islands) -------------------------------
WITH d AS (
    SELECT DISTINCT customer_id, order_date FROM gold.vw_sales_enriched
),
g AS (
    SELECT customer_id, order_date,
           DATEADD(DAY, -ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_date), order_date) AS grp
    FROM d
)
SELECT TOP 10 customer_id, MIN(order_date) AS streak_start, MAX(order_date) AS streak_end, COUNT(*) AS streak_days
FROM g
GROUP BY customer_id, grp
ORDER BY streak_days DESC;
