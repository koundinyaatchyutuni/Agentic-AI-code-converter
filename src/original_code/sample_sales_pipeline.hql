-- =====================================================================
-- sample_sales_pipeline.hql
-- Medium-complexity HiveQL test file for HQL -> BigQuery conversion
-- Covers: DDL with partitions/ORC, dynamic partition insert, CTEs,
--         window functions, LATERAL VIEW explode, JSON parsing,
--         Hive date functions, NVL, collect_set, DISTRIBUTE/SORT BY
-- =====================================================================

SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.parallel = true;


-- ---------------------------------------------------------------------
-- Query 1: Create a partitioned, ORC-backed summary table
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sales_dw.daily_customer_summary (
    customer_id        BIGINT,
    customer_name      STRING,
    total_orders       INT,
    total_amount       DECIMAL(18,2),
    avg_order_value    DOUBLE,
    product_categories ARRAY<STRING>,
    last_order_ts      TIMESTAMP
)
COMMENT 'Daily aggregated customer sales summary'
PARTITIONED BY (order_date STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');


-- ---------------------------------------------------------------------
-- Query 2: Dynamic partition insert with joins, JSON parsing,
--          date functions and collect_set
-- ---------------------------------------------------------------------
INSERT OVERWRITE TABLE sales_dw.daily_customer_summary PARTITION (order_date)
SELECT
    o.customer_id,
    NVL(c.first_name, 'UNKNOWN') || ' ' || NVL(c.last_name, '')            AS customer_name,
    COUNT(DISTINCT o.order_id)                                             AS total_orders,
    CAST(SUM(o.quantity * o.unit_price) AS DECIMAL(18,2))                  AS total_amount,
    ROUND(SUM(o.quantity * o.unit_price) / COUNT(DISTINCT o.order_id), 2)  AS avg_order_value,
    collect_set(get_json_object(o.product_info, '$.category'))             AS product_categories,
    MAX(from_unixtime(o.order_epoch))                                      AS last_order_ts,
    from_unixtime(o.order_epoch, 'yyyy-MM-dd')                             AS order_date
FROM sales_raw.orders o
LEFT OUTER JOIN sales_raw.customers c
    ON o.customer_id = c.customer_id
WHERE from_unixtime(o.order_epoch, 'yyyy-MM-dd') >= date_sub(current_date, 7)
  AND o.status NOT IN ('CANCELLED', 'REFUNDED')
  AND o.product_info IS NOT NULL
GROUP BY
    o.customer_id,
    c.first_name,
    c.last_name,
    from_unixtime(o.order_epoch, 'yyyy-MM-dd')
DISTRIBUTE BY order_date;


-- ---------------------------------------------------------------------
-- Query 3: CTEs + window functions (ranking, running totals, LAG)
-- ---------------------------------------------------------------------
WITH customer_daily AS (
    SELECT
        customer_id,
        customer_name,
        order_date,
        total_amount,
        total_orders
    FROM sales_dw.daily_customer_summary
    WHERE order_date BETWEEN '2026-11-01' AND '2026-11-30'
),
ranked AS (
    SELECT
        customer_id,
        customer_name,
        order_date,
        total_amount,
        SUM(total_amount) OVER (
            PARTITION BY customer_id
            ORDER BY order_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                                         AS running_total,
        LAG(total_amount, 1, 0) OVER (
            PARTITION BY customer_id ORDER BY order_date
        )                                                         AS prev_day_amount,
        DENSE_RANK() OVER (
            PARTITION BY order_date ORDER BY total_amount DESC
        )                                                         AS daily_rank,
        datediff(order_date, MIN(order_date) OVER (PARTITION BY customer_id)) AS days_since_first_order
    FROM customer_daily
)
SELECT
    customer_id,
    customer_name,
    order_date,
    total_amount,
    running_total,
    CASE
        WHEN prev_day_amount = 0 THEN NULL
        ELSE ROUND((total_amount - prev_day_amount) / prev_day_amount * 100, 2)
    END                                                           AS pct_change_vs_prev,
    daily_rank,
    days_since_first_order
FROM ranked
WHERE daily_rank <= 10
SORT BY order_date, daily_rank;


-- ---------------------------------------------------------------------
-- Query 4: LATERAL VIEW explode, regexp, concat_ws, HAVING
-- ---------------------------------------------------------------------
SELECT
    category,
    regexp_extract(lower(category), '^([a-z]+)', 1)               AS category_root,
    COUNT(DISTINCT s.customer_id)                                  AS unique_customers,
    SUM(s.total_amount)                                            AS category_revenue,
    concat_ws(',', collect_set(CAST(s.customer_id AS STRING)))     AS customer_list,
    unix_timestamp() - unix_timestamp(MAX(s.last_order_ts))        AS seconds_since_last_order
FROM sales_dw.daily_customer_summary s
LATERAL VIEW explode(s.product_categories) cat_tbl AS category
WHERE s.order_date >= date_format(add_months(current_date, -1), 'yyyy-MM-dd')
  AND size(s.product_categories) > 0
GROUP BY category
HAVING SUM(s.total_amount) > 1000
ORDER BY category_revenue DESC
LIMIT 50;
