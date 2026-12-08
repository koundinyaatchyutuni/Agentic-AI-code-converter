-- CONVERTED: Removed Hive execution properties (not applicable in BigQuery):
--   SET hive.exec.dynamic.partition = true;
--   SET hive.exec.dynamic.partition.mode = nonstrict;
--   SET hive.exec.parallel = true;

-- CONVERTED: Mapped Hive types (BIGINT->INT64, INT->INT64, DECIMAL(18,2)->NUMERIC(18,2),
--   DOUBLE->FLOAT64, TIMESTAMP->DATETIME), moved partition column order_date into schema,
--   converted COMMENT to OPTIONS(description=...), and dropped STORED AS ORC / TBLPROPERTIES.
-- TODO(REVIEW): BigQuery does not support PARTITION BY on STRING columns. Partitioning was omitted
--   to preserve the STRING data type of order_date; change order_date to DATE and add
--   `PARTITION BY order_date` if table partitioning is required.
CREATE TABLE IF NOT EXISTS `{{project}}.sales_dw.daily_customer_summary` (
    customer_id        INT64,
    customer_name      STRING,
    total_orders       INT64,
    total_amount       NUMERIC(18, 2),
    avg_order_value    FLOAT64,
    product_categories ARRAY<STRING>,
    last_order_ts      DATETIME,
    order_date         STRING
)
OPTIONS (
    description = 'Daily aggregated customer sales summary'
);

-- CONVERTED: Replaced dynamic-partition INSERT OVERWRITE with a TEMP TABLE + transactional
--   DELETE/INSERT so only partitions present in the result set are overwritten.
-- CONVERTED: Removed Hive `DISTRIBUTE BY order_date` (execution hint; not applicable in BigQuery).
-- TODO(REVIEW): Hive from_unixtime() uses the cluster/session timezone, whereas BigQuery
--   TIMESTAMP_SECONDS() / DATETIME() / FORMAT_TIMESTAMP() default to UTC. Pass an explicit
--   time_zone argument (e.g., 'America/New_York') if Hive data is not UTC-based.
CREATE TEMP TABLE tmp_daily_customer_summary AS
SELECT
    o.customer_id,
    CONCAT(IFNULL(c.first_name, 'UNKNOWN'), ' ', IFNULL(c.last_name, ''))                          AS customer_name,
    COUNT(DISTINCT o.order_id)                                                                     AS total_orders,
    SAFE_CAST(SUM(o.quantity * o.unit_price) AS NUMERIC(18, 2))                                    AS total_amount,
    SAFE_CAST(ROUND(SAFE_DIVIDE(SUM(o.quantity * o.unit_price), COUNT(DISTINCT o.order_id)), 2) AS FLOAT64) AS avg_order_value,
    IFNULL(ARRAY_AGG(DISTINCT JSON_EXTRACT_SCALAR(o.product_info, '$.category') IGNORE NULLS), []) AS product_categories,
    MAX(DATETIME(TIMESTAMP_SECONDS(o.order_epoch)))                                                AS last_order_ts,
    FORMAT_TIMESTAMP('%Y-%m-%d', TIMESTAMP_SECONDS(o.order_epoch))                                 AS order_date
FROM `{{project}}.sales_raw.orders` o
LEFT OUTER JOIN `{{project}}.sales_raw.customers` c
    ON o.customer_id = c.customer_id
WHERE FORMAT_TIMESTAMP('%Y-%m-%d', TIMESTAMP_SECONDS(o.order_epoch)) >= FORMAT_DATE('%Y-%m-%d', DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY))
  AND o.status NOT IN ('CANCELLED', 'REFUNDED')
  AND o.product_info IS NOT NULL
GROUP BY
    o.customer_id,
    c.first_name,
    c.last_name,
    FORMAT_TIMESTAMP('%Y-%m-%d', TIMESTAMP_SECONDS(o.order_epoch));

BEGIN TRANSACTION;

DELETE FROM `{{project}}.sales_dw.daily_customer_summary`
WHERE order_date IN (
    SELECT DISTINCT order_date
    FROM tmp_daily_customer_summary
    WHERE order_date IS NOT NULL
);

INSERT INTO `{{project}}.sales_dw.daily_customer_summary` (
    customer_id,
    customer_name,
    total_orders,
    total_amount,
    avg_order_value,
    product_categories,
    last_order_ts,
    order_date
)
SELECT
    customer_id,
    customer_name,
    total_orders,
    total_amount,
    avg_order_value,
    product_categories,
    last_order_ts,
    order_date
FROM tmp_daily_customer_summary;

COMMIT TRANSACTION;

DROP TABLE tmp_daily_customer_summary;

WITH customer_daily AS (
    SELECT
        customer_id,
        customer_name,
        order_date,
        total_amount,
        total_orders
    FROM `{{project}}.sales_dw.daily_customer_summary`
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
        -- CONVERTED: Cast default 0 to NUMERIC to match total_amount type explicitly.
        LAG(total_amount, 1, CAST(0 AS NUMERIC)) OVER (
            PARTITION BY customer_id ORDER BY order_date
        )                                                         AS prev_day_amount,
        DENSE_RANK() OVER (
            PARTITION BY order_date ORDER BY total_amount DESC
        )                                                         AS daily_rank,
        -- CONVERTED: Cast STRING order_date explicitly to DATE for DATE_DIFF.
        DATE_DIFF(
            SAFE_CAST(order_date AS DATE),
            SAFE_CAST(MIN(order_date) OVER (PARTITION BY customer_id) AS DATE),
            DAY
        )                                                         AS days_since_first_order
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
        ELSE ROUND(SAFE_DIVIDE(total_amount - prev_day_amount, prev_day_amount) * 100, 2)
    END                                                           AS pct_change_vs_prev,
    daily_rank,
    days_since_first_order
FROM ranked
WHERE daily_rank <= 10
-- CONVERTED: Hive SORT BY (per-reducer sort) converted to BigQuery ORDER BY (global sort).
-- TODO(REVIEW): Confirm global ordering by (order_date, daily_rank) is desired; remove ORDER BY if order does not matter.
ORDER BY order_date, daily_rank;

SELECT
    category,
    -- CONVERTED: Hive regexp_extract returns '' on no-match (and NULL on NULL input), whereas BigQuery REGEXP_EXTRACT returns NULL on no-match.
    CASE
        WHEN category IS NULL THEN NULL
        ELSE IFNULL(REGEXP_EXTRACT(LOWER(category), r'^([a-z]+)'), '')
    END                                                            AS category_root,
    COUNT(DISTINCT s.customer_id)                                  AS unique_customers,
    SUM(s.total_amount)                                            AS category_revenue,
    IFNULL(STRING_AGG(DISTINCT SAFE_CAST(s.customer_id AS STRING), ','), '') AS customer_list,
    -- TODO(REVIEW): TIMESTAMP(MAX(s.last_order_ts)) interprets DATETIME as UTC. Pass a time_zone if last_order_ts is non-UTC.
    UNIX_SECONDS(CURRENT_TIMESTAMP()) - UNIX_SECONDS(TIMESTAMP(MAX(s.last_order_ts))) AS seconds_since_last_order
FROM `{{project}}.sales_dw.daily_customer_summary` s
CROSS JOIN UNNEST(s.product_categories) AS category
WHERE s.order_date >= FORMAT_DATE('%Y-%m-%d', DATE_ADD(CURRENT_DATE(), INTERVAL -1 MONTH))
  AND IFNULL(ARRAY_LENGTH(s.product_categories), -1) > 0
GROUP BY category
HAVING SUM(s.total_amount) > 1000
ORDER BY category_revenue DESC
LIMIT 50;