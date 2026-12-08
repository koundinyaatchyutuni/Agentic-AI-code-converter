-- Monthly revenue rollups with GROUPING SETS / CUBE, fiscal calendar math and ranking.
SET hive.groupby.orderby.position.alias = true;

DROP TABLE IF EXISTS finance.revenue_rollup_monthly;
CREATE TABLE finance.revenue_rollup_monthly
STORED AS PARQUET
AS
SELECT
    region,
    product_line,
    fiscal_quarter,
    GROUPING__ID                                                    AS grouping_level,
    SUM(net_amount)                                                 AS revenue,
    SUM(net_amount) - SUM(cost_amount)                              AS gross_margin,
    ROUND(SUM(net_amount - cost_amount) / SUM(net_amount) * 100, 1) AS margin_pct,
    COUNT(DISTINCT invoice_id)                                      AS invoices
FROM (
    SELECT
        i.invoice_id,
        upper(c.region)                                             AS region,
        nvl(p.product_line, 'UNKNOWN')                              AS product_line,
        CAST(i.net_amount AS DECIMAL(18,2))                         AS net_amount,
        CAST(i.cost_amount AS DECIMAL(18,2))                        AS cost_amount,
        concat('FY', CAST(year(add_months(i.invoice_date, 3)) AS STRING),
               '-Q', CAST(ceil(month(add_months(i.invoice_date, 3)) / 3) AS STRING)) AS fiscal_quarter
    FROM finance.invoices i
    JOIN finance.customers c ON i.customer_id = c.customer_id
    LEFT OUTER JOIN finance.products p ON i.product_id = p.product_id
    WHERE i.invoice_date >= trunc(add_months(current_date, -12), 'MM')
      AND i.invoice_date <  trunc(current_date, 'MM')
      AND i.status NOT IN ('VOID', 'DRAFT')
) base
GROUP BY region, product_line, fiscal_quarter
GROUPING SETS ((region, product_line, fiscal_quarter), (region, fiscal_quarter), (fiscal_quarter), ());

-- Top 3 product lines per region by trailing-year revenue, plus month-over-month trend.
SELECT region, product_line, revenue, rnk, revenue_share, months_active, last_invoice_gap_days
FROM (
    SELECT
        upper(c.region)                                                       AS region,
        p.product_line,
        SUM(i.net_amount)                                                     AS revenue,
        DENSE_RANK() OVER (PARTITION BY upper(c.region) ORDER BY SUM(i.net_amount) DESC) AS rnk,
        SUM(i.net_amount) / SUM(SUM(i.net_amount)) OVER (PARTITION BY upper(c.region))   AS revenue_share,
        COUNT(DISTINCT date_format(i.invoice_date, 'yyyy-MM'))                AS months_active,
        datediff(current_date, MAX(i.invoice_date))                           AS last_invoice_gap_days
    FROM finance.invoices i
    JOIN finance.customers c ON i.customer_id = c.customer_id
    JOIN finance.products p  ON i.product_id = p.product_id
    WHERE i.invoice_date >= add_months(current_date, -12)
    GROUP BY upper(c.region), p.product_line
) ranked
WHERE rnk <= 3
CLUSTER BY region;
