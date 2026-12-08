-- Slowly changing dimension (Type 2) for customers using Hive ACID MERGE.
-- CONVERTED: Removed Hive concurrency/transaction SET statements; BigQuery supports ACID DML natively.
-- TODO(REVIEW): Replace @load_date query parameter (or DECLARE load_date) with the appropriate type matching staging.customers_delta.load_dt (STRING vs DATE).

CREATE TABLE IF NOT EXISTS `{{PROJECT_ID}}.dw.dim_customer` (
    customer_sk      INT64,
    customer_id      STRING,
    full_name        STRING,
    email            STRING,
    tier             STRING,
    address          STRUCT<street STRING, city STRING, zip STRING>,
    effective_from   DATE,
    effective_to     DATE,
    is_current       BOOL
)
-- CONVERTED: CLUSTERED BY (customer_id) INTO 16 BUCKETS -> CLUSTER BY customer_id (BigQuery manages bucket sizing automatically).
-- CONVERTED: Dropped STORED AS ORC and TBLPROPERTIES ('transactional' = 'true'); BigQuery manages storage and ACID transactions natively.
CLUSTER BY customer_id;

-- Close out rows whose tracked attributes changed.
MERGE INTO `{{PROJECT_ID}}.dw.dim_customer` AS tgt
USING (
    SELECT
        customer_id,
        -- CONVERTED: Hive concat_ws skips NULLs and returns '' if all values are NULL; ARRAY_TO_STRING replicates this behavior.
        ARRAY_TO_STRING([INITCAP(TRIM(first_name)), INITCAP(TRIM(last_name))], ' ') AS full_name,
        LOWER(REGEXP_REPLACE(email, r'\s+', ''))                                   AS email,
        CASE WHEN lifetime_spend >= 10000 THEN 'GOLD'
             WHEN lifetime_spend >= 1000  THEN 'SILVER'
             ELSE 'BRONZE' END                                                     AS tier,
        STRUCT(
            street AS street,
            city AS city,
            LPAD(SAFE_CAST(zip AS STRING), 5, '0') AS zip
        )                                                                          AS address
    FROM `{{PROJECT_ID}}.staging.customers_delta`
    WHERE load_dt = @load_date
) AS src
ON tgt.customer_id = src.customer_id AND tgt.is_current = TRUE
WHEN MATCHED AND (tgt.email <> src.email OR tgt.tier <> src.tier OR tgt.address.zip <> src.address.zip) THEN
    UPDATE SET effective_to = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY), is_current = FALSE
WHEN NOT MATCHED THEN
    INSERT VALUES (
        -- TODO(REVIEW): Hive hash() has no direct algorithm equivalent in BigQuery; replaced with FARM_FINGERPRINT on JSON-serialized struct.
        ABS(FARM_FINGERPRINT(TO_JSON_STRING(STRUCT(src.customer_id, CURRENT_DATETIME())))),
        src.customer_id, src.full_name, src.email, src.tier, src.address,
        CURRENT_DATE(), SAFE_CAST('9999-12-31' AS DATE), TRUE
    );

-- Insert the new current version for customers that were just closed out.
-- CONVERTED: Removed TABLE keyword from INSERT INTO TABLE.
INSERT INTO `{{PROJECT_ID}}.dw.dim_customer`
SELECT
    -- TODO(REVIEW): Hive hash() has no direct algorithm equivalent in BigQuery; replaced with FARM_FINGERPRINT on JSON-serialized struct.
    ABS(FARM_FINGERPRINT(TO_JSON_STRING(STRUCT(s.customer_id, CURRENT_DATETIME())))) AS customer_sk,
    s.customer_id,
    ARRAY_TO_STRING([INITCAP(TRIM(s.first_name)), INITCAP(TRIM(s.last_name))], ' '),
    LOWER(REGEXP_REPLACE(s.email, r'\s+', '')),
    CASE WHEN s.lifetime_spend >= 10000 THEN 'GOLD'
         WHEN s.lifetime_spend >= 1000  THEN 'SILVER'
         ELSE 'BRONZE' END,
    STRUCT(
        s.street AS street,
        s.city AS city,
        LPAD(SAFE_CAST(s.zip AS STRING), 5, '0') AS zip
    ),
    CURRENT_DATE(),
    SAFE_CAST('9999-12-31' AS DATE),
    TRUE
FROM `{{PROJECT_ID}}.staging.customers_delta` AS s
-- CONVERTED: Replaced LEFT SEMI JOIN with EXISTS subquery to preserve single-row match semantics.
WHERE s.load_dt = @load_date
  AND EXISTS (
      SELECT 1
      FROM `{{PROJECT_ID}}.dw.dim_customer` AS closed
      WHERE closed.customer_id = s.customer_id
        AND closed.effective_to = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
        AND closed.is_current = FALSE
  );