-- CONVERTED: Removed Hive session settings (SET hive.exec.dynamic.partition, SET hive.exec.dynamic.partition.mode, SET hive.mapred.mode); not applicable in BigQuery.

WITH
-- 1. Normalize raw customer records and retain the latest version.
customer_ranked AS (
    SELECT
        c.customer_id,
        UPPER(TRIM(c.email)) AS normalized_email,
        -- CONVERTED: Specified whitespace delimiters in INITCAP to match Hive whitespace-only word splitting.
        INITCAP(TRIM(c.first_name), ' \t\n\r\f\v') AS first_name,
        INITCAP(TRIM(c.last_name), ' \t\n\r\f\v') AS last_name,
        IFNULL(c.customer_segment, 'UNCLASSIFIED') AS customer_segment,
        IFNULL(c.country_code, 'UNKNOWN') AS country_code,
        -- CONVERTED: Hive TIMESTAMP (no TZ) mapped to DATETIME with SAFE_CAST to return NULL on invalid input.
        -- TODO(REVIEW): Confirm whether raw timestamps are UTC-based (use TIMESTAMP) or timezone-naive (DATETIME).
        SAFE_CAST(c.created_at AS DATETIME) AS customer_created_at,
        c.updated_at,
        ROW_NUMBER() OVER (
            PARTITION BY c.customer_id
            ORDER BY c.updated_at DESC, c.ingestion_ts DESC
        ) AS customer_rn
    FROM `{{PROJECT_ID}}.raw_ecommerce.customers` AS c
    WHERE c.customer_id IS NOT NULL
      AND COALESCE(c.is_deleted, 0) = 0
),
customers AS (
    SELECT
        customer_id,
        normalized_email,
        first_name,
        last_name,
        CONCAT(first_name, ' ', last_name) AS customer_name,
        customer_segment,
        country_code,
        customer_created_at
    FROM customer_ranked
    WHERE customer_rn = 1
),

-- 2. Deduplicate order headers.
order_ranked AS (
    SELECT
        o.order_id,
        o.customer_id,
        o.order_status,
        UPPER(IFNULL(o.currency_code, 'USD')) AS currency_code,
        -- CONVERTED: Hive TIMESTAMP mapped to DATETIME with SAFE_CAST.
        SAFE_CAST(o.order_ts AS DATETIME) AS order_ts,
        -- CONVERTED: Hive TO_DATE replaced with DATE(SAFE_CAST(... AS DATETIME)) to handle both string and timestamp inputs.
        DATE(SAFE_CAST(o.order_ts AS DATETIME)) AS order_date,
        -- CONVERTED: Used NUMERIC '0.00' fallback to avoid unintended coercion of NUMERIC columns to FLOAT64.
        IFNULL(o.shipping_amount, NUMERIC '0.00') AS shipping_amount,
        IFNULL(o.discount_amount, NUMERIC '0.00') AS discount_amount,
        IFNULL(o.tax_amount, NUMERIC '0.00') AS tax_amount,
        o.updated_at,
        ROW_NUMBER() OVER (
            PARTITION BY o.order_id
            ORDER BY o.updated_at DESC, o.ingestion_ts DESC
        ) AS order_rn
    FROM `{{PROJECT_ID}}.raw_ecommerce.orders` AS o
    WHERE o.order_id IS NOT NULL
      -- CONVERTED: Replaced ADD_MONTHS(CURRENT_DATE, -12) with DATE_ADD and explicit DATETIME casts.
      AND SAFE_CAST(o.order_ts AS DATETIME) >= CAST(DATE_ADD(CURRENT_DATE(), INTERVAL -12 MONTH) AS DATETIME)
),
orders AS (
    SELECT
        order_id,
        customer_id,
        order_status,
        currency_code,
        order_ts,
        order_date,
        shipping_amount,
        discount_amount,
        tax_amount
    FROM order_ranked
    WHERE order_rn = 1
      AND order_status NOT IN ('CANCELLED', 'TEST')
),

-- 3. Explode order items stored as an array of structs.
--    CONVERTED: Replaced Hive LATERAL VIEW EXPLODE with BigQuery CROSS JOIN UNNEST.
order_items_exploded AS (
    SELECT
        oi.order_id,
        item.product_id,
        item.product_name,
        item.category,
        SAFE_CAST(item.quantity AS INT64) AS quantity,
        SAFE_CAST(item.unit_price AS NUMERIC) AS unit_price,
        IFNULL(SAFE_CAST(item.item_discount AS NUMERIC), NUMERIC '0.00')
            AS item_discount
    FROM `{{PROJECT_ID}}.raw_ecommerce.order_items` AS oi
    CROSS JOIN UNNEST(oi.items) AS item
    WHERE oi.order_id IS NOT NULL
),
item_amounts AS (
    SELECT
        order_id,
        product_id,
        product_name,
        category,
        quantity,
        unit_price,
        item_discount,
        (quantity * unit_price) - item_discount AS net_item_amount
    FROM order_items_exploded
    WHERE quantity > 0
      AND unit_price >= 0
),

-- 4. Aggregate item-level values to order level.
order_item_summary AS (
    SELECT
        order_id,
        COUNT(DISTINCT product_id) AS distinct_products,
        SUM(quantity) AS total_units,
        SUM(net_item_amount) AS merchandise_amount,
        SUM(CASE
                WHEN category = 'Electronics' THEN net_item_amount
                ELSE 0
            END) AS electronics_amount,
        SUM(CASE
                WHEN category = 'Fashion' THEN net_item_amount
                ELSE 0
            END) AS fashion_amount,
        -- CONVERTED: Hive COLLECT_SET drops NULLs; mapped to ARRAY_AGG(DISTINCT ... IGNORE NULLS).
        -- TODO(REVIEW): If all categories in an order are NULL, Hive COLLECT_SET returns [] whereas BigQuery ARRAY_AGG returns NULL.
        ARRAY_AGG(DISTINCT category IGNORE NULLS) AS purchased_categories,
        -- CONVERTED: Replaced CONCAT_WS('|', SORT_ARRAY(COLLECT_SET(...))) with IFNULL(ARRAY_TO_STRING(ARRAY_AGG(... ORDER BY ...), '|'), '').
        IFNULL(
            ARRAY_TO_STRING(
                ARRAY_AGG(DISTINCT category IGNORE NULLS ORDER BY category),
                '|'
            ),
            ''
        ) AS category_list
    FROM item_amounts
    GROUP BY order_id
),

-- 5. Identify the latest successful payment per order.
payment_ranked AS (
    SELECT
        p.payment_id,
        p.order_id,
        p.payment_method,
        p.payment_status,
        SAFE_CAST(p.amount AS NUMERIC) AS payment_amount,
        p.payment_ts,
        ROW_NUMBER() OVER (
            PARTITION BY p.order_id
            ORDER BY p.payment_ts DESC, p.ingestion_ts DESC
        ) AS payment_rn
    FROM `{{PROJECT_ID}}.raw_ecommerce.payments` AS p
    WHERE p.payment_status IN ('CAPTURED', 'SETTLED')
),
payments AS (
    SELECT
        order_id,
        payment_method,
        payment_amount,
        payment_ts
    FROM payment_ranked
    WHERE payment_rn = 1
),

-- 6. Aggregate refunds and calculate refunded order value.
refunds AS (
    SELECT
        r.order_id,
        SUM(SAFE_CAST(r.refund_amount AS NUMERIC)) AS total_refund_amount,
        COUNT(DISTINCT r.refund_id) AS refund_count,
        MAX(r.refund_ts) AS latest_refund_ts
    FROM `{{PROJECT_ID}}.raw_ecommerce.refunds` AS r
    WHERE r.refund_status = 'COMPLETED'
    GROUP BY r.order_id
),

-- 7. Calculate customer support activity in the last year.
support_summary AS (
    SELECT
        s.customer_id,
        COUNT(DISTINCT s.ticket_id) AS support_ticket_count,
        SUM(CASE WHEN s.ticket_status = 'OPEN' THEN 1 ELSE 0 END)
            AS open_ticket_count,
        MAX(s.created_at) AS latest_support_contact,
        AVG(
            CASE
                WHEN s.resolution_hours IS NOT NULL
                THEN SAFE_CAST(s.resolution_hours AS FLOAT64)
                ELSE NULL
            END
        ) AS avg_resolution_hours
    FROM `{{PROJECT_ID}}.raw_ecommerce.support_tickets` AS s
    WHERE SAFE_CAST(s.created_at AS DATETIME) >= CAST(DATE_ADD(CURRENT_DATE(), INTERVAL -12 MONTH) AS DATETIME)
    GROUP BY s.customer_id
),

-- 8. Join order, customer, payment, refund and item aggregates.
order_enriched AS (
    SELECT
        o.order_id,
        o.customer_id,
        o.order_ts,
        o.order_date,
        o.order_status,
        o.currency_code,
        c.customer_name,
        c.normalized_email,
        c.customer_segment,
        c.country_code,
        IFNULL(oi.distinct_products, 0) AS distinct_products,
        IFNULL(oi.total_units, 0) AS total_units,
        IFNULL(oi.merchandise_amount, NUMERIC '0.00') AS merchandise_amount,
        IFNULL(oi.electronics_amount, NUMERIC '0.00') AS electronics_amount,
        IFNULL(oi.fashion_amount, NUMERIC '0.00') AS fashion_amount,
        oi.category_list,
        o.shipping_amount,
        o.discount_amount,
        o.tax_amount,
        IFNULL(p.payment_method, 'UNKNOWN') AS payment_method,
        IFNULL(p.payment_amount, NUMERIC '0.00') AS payment_amount,
        IFNULL(r.total_refund_amount, NUMERIC '0.00') AS total_refund_amount,
        IFNULL(r.refund_count, 0) AS refund_count,
        r.latest_refund_ts,
        (
            IFNULL(oi.merchandise_amount, NUMERIC '0.00')
            + o.shipping_amount
            + o.tax_amount
            - o.discount_amount
        ) AS gross_order_amount
    FROM orders AS o
    INNER JOIN customers AS c
        ON o.customer_id = c.customer_id
    LEFT JOIN order_item_summary AS oi
        ON o.order_id = oi.order_id
    LEFT JOIN payments AS p
        ON o.order_id = p.order_id
    LEFT JOIN refunds AS r
        ON o.order_id = r.order_id
),

-- 9. Derive net order amount and customer-level sequence.
order_metrics AS (
    SELECT
        oe.*,
        GREATEST(
            gross_order_amount - total_refund_amount,
            NUMERIC '0'
        ) AS net_order_amount,
        DATE_DIFF(CURRENT_DATE(), DATE(order_ts), DAY) AS order_age_days,
        EXTRACT(MONTH FROM order_ts) AS order_month,
        EXTRACT(QUARTER FROM order_ts) AS order_quarter,
        EXTRACT(YEAR FROM order_ts) AS order_year,
        FORMAT_DATETIME('%Y-%m', order_ts) AS order_year_month,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY order_ts
        ) AS customer_order_number,
        LAG(order_ts, 1) OVER (
            PARTITION BY customer_id
            ORDER BY order_ts
        ) AS previous_order_ts,
        LEAD(order_ts, 1) OVER (
            PARTITION BY customer_id
            ORDER BY order_ts
        ) AS next_order_ts,
        SUM(gross_order_amount) OVER (
            PARTITION BY customer_id
            ORDER BY order_ts
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS customer_running_gross_amount,
        AVG(gross_order_amount) OVER (
            PARTITION BY customer_segment
        ) AS segment_avg_order_amount
    FROM order_enriched AS oe
),

-- 10. Compute customer-level aggregates.
customer_aggregates AS (
    SELECT
        customer_id,
        COUNT(DISTINCT order_id) AS lifetime_order_count,
        SUM(net_order_amount) AS lifetime_net_revenue,
        AVG(net_order_amount) AS avg_order_value,
        MAX(order_ts) AS last_order_ts,
        MIN(order_ts) AS first_order_ts,
        SUM(total_refund_amount) AS lifetime_refund_amount,
        SUM(total_units) AS lifetime_units,
        SUM(CASE WHEN refund_count > 0 THEN 1 ELSE 0 END)
            AS refunded_order_count,
        COUNT(DISTINCT CASE
            WHEN order_status = 'DELIVERED' THEN order_id
        END) AS delivered_order_count
    FROM order_metrics
    GROUP BY customer_id
),

-- 11. Rank customers within each country and segment.
customer_rankings AS (
    SELECT
        ca.*,
        c.customer_name,
        c.normalized_email,
        c.customer_segment,
        c.country_code,
        c.customer_created_at,
        DENSE_RANK() OVER (
            PARTITION BY c.country_code
            ORDER BY ca.lifetime_net_revenue DESC
        ) AS country_revenue_rank,
        RANK() OVER (
            PARTITION BY c.customer_segment
            ORDER BY ca.avg_order_value DESC
        ) AS segment_aov_rank,
        NTILE(5) OVER (
            ORDER BY ca.lifetime_net_revenue DESC
        ) AS revenue_quintile
    FROM customer_aggregates AS ca
    INNER JOIN customers AS c
        ON ca.customer_id = c.customer_id
),

-- 12. Combine customer metrics with support metrics and classify customers.
final_customer_metrics AS (
    SELECT
        cr.customer_id,
        cr.customer_name,
        cr.normalized_email,
        cr.customer_segment,
        cr.country_code,
        cr.customer_created_at,
        cr.lifetime_order_count,
        cr.lifetime_net_revenue,
        cr.avg_order_value,
        cr.last_order_ts,
        cr.first_order_ts,
        cr.lifetime_refund_amount,
        cr.lifetime_units,
        cr.refunded_order_count,
        cr.delivered_order_count,
        cr.country_revenue_rank,
        cr.segment_aov_rank,
        cr.revenue_quintile,
        IFNULL(ss.support_ticket_count, 0) AS support_ticket_count,
        IFNULL(ss.open_ticket_count, 0) AS open_ticket_count,
        ss.latest_support_contact,
        ss.avg_resolution_hours,
        CASE
            WHEN cr.lifetime_net_revenue >= 10000 THEN 'PLATINUM'
            WHEN cr.lifetime_net_revenue >= 5000 THEN 'GOLD'
            WHEN cr.lifetime_net_revenue >= 1000 THEN 'SILVER'
            ELSE 'BRONZE'
        END AS loyalty_tier,
        CASE
            WHEN DATE_DIFF(CURRENT_DATE(), DATE(cr.last_order_ts), DAY) > 180
                THEN 'CHURN_RISK'
            WHEN DATE_DIFF(CURRENT_DATE(), DATE(cr.last_order_ts), DAY) > 90
                THEN 'AT_RISK'
            ELSE 'ACTIVE'
        END AS customer_activity_status,
        CASE
            WHEN cr.lifetime_order_count >= 10
                 AND cr.lifetime_net_revenue >= 5000
                THEN 'HIGH_VALUE_REPEAT'
            WHEN cr.lifetime_order_count = 1
                THEN 'ONE_TIME'
            ELSE 'REGULAR'
        END AS customer_type,
        -- CONVERTED: Used SAFE_DIVIDE and parameterized NUMERIC(10, 4) with SAFE_CAST to preserve Hive DECIMAL(10, 4) and NULL-on-overflow/zero semantics.
        IFNULL(
            SAFE_CAST(
                SAFE_DIVIDE(
                    cr.lifetime_refund_amount,
                    NULLIF(cr.lifetime_net_revenue, 0)
                ) AS NUMERIC(10, 4)
            ),
            NUMERIC '0'
        ) AS refund_rate
    FROM customer_rankings AS cr
    LEFT JOIN support_summary AS ss
        ON cr.customer_id = ss.customer_id
)

-- 13. Final output with partition-friendly date fields.
SELECT
    customer_id,
    customer_name,
    normalized_email,
    customer_segment,
    country_code,
    customer_created_at,
    lifetime_order_count,
    ROUND(lifetime_net_revenue, 2) AS lifetime_net_revenue,
    ROUND(avg_order_value, 2) AS avg_order_value,
    last_order_ts,
    first_order_ts,
    ROUND(lifetime_refund_amount, 2) AS lifetime_refund_amount,
    lifetime_units,
    refunded_order_count,
    delivered_order_count,
    country_revenue_rank,
    segment_aov_rank,
    revenue_quintile,
    support_ticket_count,
    open_ticket_count,
    latest_support_contact,
    ROUND(avg_resolution_hours, 2) AS avg_resolution_hours,
    loyalty_tier,
    customer_activity_status,
    customer_type,
    refund_rate,
    -- CONVERTED: Mapped CURRENT_TIMESTAMP and DATE_FORMAT to CURRENT_DATETIME() / FORMAT_DATETIME (UTC).
    FORMAT_DATETIME('%Y-%m-%d %H:%M:%S', CURRENT_DATETIME())
        AS pipeline_run_ts,
    -- CONVERTED: Mapped FROM_UNIXTIME(UNIX_TIMESTAMP()) to FORMAT_TIMESTAMP with TIMESTAMP_SECONDS(UNIX_SECONDS(CURRENT_TIMESTAMP())) (UTC).
    FORMAT_TIMESTAMP(
        '%Y-%m-%d %H:%M:%S',
        TIMESTAMP_SECONDS(UNIX_SECONDS(CURRENT_TIMESTAMP()))
    ) AS pipeline_run_ts_unix
FROM final_customer_metrics
WHERE lifetime_order_count > 0
  AND customer_id IS NOT NULL
-- CONVERTED: Hive DISTRIBUTE BY ... SORT BY ... replaced with global ORDER BY.
-- TODO(REVIEW): Hive DISTRIBUTE BY ... SORT BY ... only sorts within each reducer; remove ORDER BY if global result ordering is not required.
ORDER BY country_code, lifetime_net_revenue DESC;