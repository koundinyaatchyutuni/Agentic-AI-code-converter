-- Slowly changing dimension (Type 2) for customers using Hive ACID MERGE.
SET hive.support.concurrency = true;
SET hive.txn.manager = org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_sk      BIGINT,
    customer_id      STRING,
    full_name        STRING,
    email            STRING,
    tier             STRING,
    address          STRUCT<street:STRING, city:STRING, zip:STRING>,
    effective_from   DATE,
    effective_to     DATE,
    is_current       BOOLEAN
)
CLUSTERED BY (customer_id) INTO 16 BUCKETS
STORED AS ORC
TBLPROPERTIES ('transactional' = 'true');

-- Close out rows whose tracked attributes changed.
MERGE INTO dw.dim_customer AS tgt
USING (
    SELECT
        customer_id,
        concat_ws(' ', initcap(trim(first_name)), initcap(trim(last_name))) AS full_name,
        lower(regexp_replace(email, '\\s+', ''))                            AS email,
        CASE WHEN lifetime_spend >= 10000 THEN 'GOLD'
             WHEN lifetime_spend >= 1000  THEN 'SILVER'
             ELSE 'BRONZE' END                                              AS tier,
        named_struct('street', street, 'city', city, 'zip', lpad(zip, 5, '0')) AS address
    FROM staging.customers_delta
    WHERE load_dt = '${hiveconf:load_date}'
) src
ON tgt.customer_id = src.customer_id AND tgt.is_current = true
WHEN MATCHED AND (tgt.email <> src.email OR tgt.tier <> src.tier OR tgt.address.zip <> src.address.zip) THEN
    UPDATE SET effective_to = date_sub(current_date, 1), is_current = false
WHEN NOT MATCHED THEN
    INSERT VALUES (
        abs(hash(src.customer_id, current_timestamp)),
        src.customer_id, src.full_name, src.email, src.tier, src.address,
        current_date, CAST('9999-12-31' AS DATE), true
    );

-- Insert the new current version for customers that were just closed out.
INSERT INTO TABLE dw.dim_customer
SELECT
    abs(hash(s.customer_id, current_timestamp)) AS customer_sk,
    s.customer_id,
    concat_ws(' ', initcap(trim(s.first_name)), initcap(trim(s.last_name))),
    lower(regexp_replace(s.email, '\\s+', '')),
    CASE WHEN s.lifetime_spend >= 10000 THEN 'GOLD'
         WHEN s.lifetime_spend >= 1000  THEN 'SILVER'
         ELSE 'BRONZE' END,
    named_struct('street', s.street, 'city', s.city, 'zip', lpad(s.zip, 5, '0')),
    current_date,
    CAST('9999-12-31' AS DATE),
    true
FROM staging.customers_delta s
LEFT SEMI JOIN (
    SELECT customer_id FROM dw.dim_customer
    WHERE effective_to = date_sub(current_date, 1) AND is_current = false
) closed ON s.customer_id = closed.customer_id
WHERE s.load_dt = '${hiveconf:load_date}';
