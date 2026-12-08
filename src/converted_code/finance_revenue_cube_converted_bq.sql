-- Monthly revenue rollups with GROUPING SETS / CUBE, fiscal calendar math and ranking.
-- CONVERTED: Removed `SET hive.groupby.orderby.position.alias = true;` (Hive session setting not applicable in BigQuery; queries use explicit expressions/aliases).

DROP TABLE IF EXISTS `{{PROJECT_ID}}.finance.revenue_rollup_monthly`;
-- CONVERTED: Removed `STORED AS PARQUET` (BigQuery manages storage format internally); added project placeholder.
CREATE TABLE `{{PROJECT_ID}}.finance.revenue_rollup_monthly` AS
SELECT
    region,
    product_line,
    fiscal_quarter,
    -- CONVERTED: Replaced Hive `GROUPING__ID` with BigQuery `GROUPING()` bitmask (MSB-first / Hive >= 2.3 convention).
    -- TODO(REVIEW): Verify Hive version used in production. Hive >= 2.3 uses standard MSB-first bitmask (4*region + 2*product_line + 1*fiscal_quarter); Hive < 2.3 used LSB-first (1*region + 2*product_line + 4*fiscal_quarter), which produces 3 instead of 6 for `(fiscal_quarter)`.
    (GROUPING(region) * 4 + GROUPING(product_line) * 2 + GROUPING(fiscal_quarter)) AS grouping_level,
    SUM(net_amount)                                                               AS revenue,
    SUM(net_amount) - SUM(cost_amount)                                            AS gross_margin,
    -- CONVERTED: Used `SAFE_DIVIDE` to match Hive returning NULL on division by zero instead of raising an error.
    ROUND(SAFE_DIVIDE(SUM(net_amount - cost_amount), SUM(net_amount)) * 100, 1)   AS margin_pct,
    COUNT(DISTINCT invoice_id)                                                    AS invoices
FROM (
    SELECT
        i.invoice_id,
        UPPER(c.region)                                                           AS region,
        -- CONVERTED: `nvl` -> `IFNULL`.
        IFNULL(p.product_line, 'UNKNOWN')                                         AS product_line,
        -- CONVERTED: `CAST(... AS DECIMAL(18,2))` -> `SAFE_CAST(... AS NUMERIC(18, 2))` to match Hive NULL-on-failure semantics.
        SAFE_CAST(i.net_amount AS NUMERIC(18, 2))                                 AS net_amount,
        SAFE_CAST(i.cost_amount AS NUMERIC(18, 2))                                AS cost_amount,
        -- CONVERTED: `add_months`/`year`/`month` -> `DATE_ADD`/`EXTRACT`; cast `CEIL` result to `INT64` before `STRING` to match Hive's `BIGINT` return type (avoids `.0`).
        CONCAT(
            'FY',
            CAST(EXTRACT(YEAR FROM DATE_ADD(SAFE_CAST(i.invoice_date AS DATE), INTERVAL 3 MONTH)) AS STRING),
            '-Q',
            CAST(CAST(CEIL(EXTRACT(MONTH FROM DATE_ADD(SAFE_CAST(i.invoice_date AS DATE), INTERVAL 3 MONTH)) / 3) AS INT64) AS STRING)
        )                                                                         AS fiscal_quarter
    FROM `{{PROJECT_ID}}.finance.invoices` i
    JOIN `{{PROJECT_ID}}.finance.customers` c ON i.customer_id = c.customer_id
    LEFT OUTER JOIN `{{PROJECT_ID}}.finance.products` p ON i.product_id = p.product_id
    -- CONVERTED: `trunc(..., 'MM')` -> `DATE_TRUNC(..., MONTH)`, `add_months` -> `DATE_ADD`, `current_date` -> `CURRENT_DATE()`.
    WHERE i.invoice_date >= DATE_TRUNC(DATE_ADD(CURRENT_DATE(), INTERVAL -12 MONTH), MONTH)
      AND i.invoice_date <  DATE_TRUNC(CURRENT_DATE(), MONTH)
      AND i.status NOT IN ('VOID', 'DRAFT')
) base
-- CONVERTED: BigQuery `GROUP BY GROUPING SETS (...)` omits the leading column list before `GROUPING SETS`.
GROUP BY GROUPING SETS (
    (region, product_line, fiscal_quarter),
    (region, fiscal_quarter),
    (fiscal_quarter),
    ()
);

-- Top 3 product lines per region by trailing-year revenue, plus month-over-month trend.
SELECT region, product_line, revenue, rnk, revenue_share, months_active, last_invoice_gap_days
FROM (
    SELECT
        UPPER(c.region)                                                                       AS region,
        p.product_line,
        SUM(i.net_amount)                                                                     AS revenue,
        DENSE_RANK() OVER (PARTITION BY UPPER(c.region) ORDER BY SUM(i.net_amount) DESC)      AS rnk,
        -- CONVERTED: Used `SAFE_DIVIDE` to match Hive returning NULL on division by zero.
        SAFE_DIVIDE(SUM(i.net_amount), SUM(SUM(i.net_amount)) OVER (PARTITION BY UPPER(c.region))) AS revenue_share,
        -- CONVERTED: `date_format(..., 'yyyy-MM')` -> `FORMAT_DATE('%Y-%m', ...)`.
        COUNT(DISTINCT FORMAT_DATE('%Y-%m', SAFE_CAST(i.invoice_date AS DATE)))               AS months_active,
        -- CONVERTED: `datediff(a, b)` -> `DATE_DIFF(a, b, DAY)`.
        DATE_DIFF(CURRENT_DATE(), SAFE_CAST(MAX(i.invoice_date) AS DATE), DAY)                AS last_invoice_gap_days
    FROM `{{PROJECT_ID}}.finance.invoices` i
    JOIN `{{PROJECT_ID}}.finance.customers` c ON i.customer_id = c.customer_id
    JOIN `{{PROJECT_ID}}.finance.products` p  ON i.product_id = p.product_id
    -- CONVERTED: `add_months(current_date, -12)` -> `DATE_ADD(CURRENT_DATE(), INTERVAL -12 MONTH)`.
    WHERE i.invoice_date >= DATE_ADD(CURRENT_DATE(), INTERVAL -12 MONTH)
    GROUP BY UPPER(c.region), p.product_line
) ranked
WHERE rnk <= 3
-- CONVERTED: Replaced Hive `CLUSTER BY region` with `ORDER BY region` (BigQuery does not support `CLUSTER BY` in SELECT queries).
-- TODO(REVIEW): Hive `CLUSTER BY` distributes and sorts within reducers (not a guaranteed global sort across multiple reducers), whereas BigQuery `ORDER BY` performs a global sort. Remove `ORDER BY region` if output ordering does not matter.
ORDER BY region;