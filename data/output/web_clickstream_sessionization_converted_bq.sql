-- Sessionize raw web clickstream events and load daily session facts.
-- CONVERTED: Removed Hive SET hive.exec.dynamic.partition / dynamic.partition.mode statements (not applicable in BigQuery).

-- TODO(REVIEW): Confirm project placeholder `{{project}}`, UTC-to-DATETIME assumption, STRING->DATE partition type change, MAP representation, and MAX(qs) replacement below.

CREATE TABLE IF NOT EXISTS `{{project}}.analytics.web_sessions` (
    session_id      STRING,
    user_id         STRING,
    -- CONVERTED: Hive TIMESTAMP (no timezone) mapped to BigQuery DATETIME; use TIMESTAMP if UTC-aware storage is preferred.
    session_start   DATETIME,
    session_end     DATETIME,
    page_views      INT64,
    landing_page    STRING,
    referrer_domain STRING,
    -- TODO(REVIEW): Hive MAP<STRING, STRING> converted to ARRAY<STRUCT<key STRING, value STRING>>; verify downstream consumers (alternative: JSON).
    utm_params      ARRAY<STRUCT<key STRING, value STRING>>,
    pages_visited   ARRAY<STRING>,
    -- TODO(REVIEW): Hive PARTITIONED BY (event_date STRING) changed to DATE column in schema because BigQuery PARTITION BY does not support STRING.
    event_date      DATE
)
PARTITION BY event_date;
-- CONVERTED: Removed STORED AS ORC (BigQuery manages storage format internally).

-- CONVERTED: Staged query output in a TEMP TABLE to replicate Hive dynamic partition INSERT OVERWRITE atomically.
CREATE TEMP TABLE _staged_web_sessions AS
WITH events AS (
    SELECT
        user_id,
        page_url,
        referrer,
        -- CONVERTED: Hive from_unixtime + CAST AS TIMESTAMP converted to BigQuery TIMESTAMP_SECONDS -> DATETIME.
        DATETIME(TIMESTAMP_SECONDS(event_ts)) AS event_time,
        -- CONVERTED: Hive str_to_map(regexp_extract(page_url, '\?(.*)$', 1), '&', '=') converted to ARRAY<STRUCT<key, value>>.
        IF(
            page_url IS NULL,
            NULL,
            ARRAY(
                SELECT AS STRUCT
                    IF(STRPOS(kv, '=') > 0, SUBSTR(kv, 1, STRPOS(kv, '=') - 1), kv) AS key,
                    IF(STRPOS(kv, '=') > 0, SUBSTR(kv, STRPOS(kv, '=') + 1), CAST(NULL AS STRING)) AS value
                FROM UNNEST(SPLIT(IFNULL(REGEXP_EXTRACT(page_url, r'\?(.*)$'), ''), '&')) AS kv
                WHERE kv != ''
            )
        ) AS qs,
        -- CONVERTED: Hive to_date(from_unixtime(event_ts)) converted to DATE(TIMESTAMP_SECONDS(event_ts)).
        DATE(TIMESTAMP_SECONDS(event_ts)) AS event_date
    FROM `{{project}}.raw.clickstream_events`
    -- CONVERTED: Replaced '${hiveconf:run_date}' with BigQuery query parameter @run_date.
    WHERE dt = @run_date
      AND user_id IS NOT NULL
),
flagged AS (
    SELECT
        *,
        CASE
            -- CONVERTED: Hive unix_timestamp() converted to UNIX_SECONDS(TIMESTAMP(...)).
            WHEN UNIX_SECONDS(TIMESTAMP(event_time))
                 - UNIX_SECONDS(TIMESTAMP(LAG(event_time) OVER (PARTITION BY user_id ORDER BY event_time))) > 1800
              OR LAG(event_time) OVER (PARTITION BY user_id ORDER BY event_time) IS NULL
            THEN 1 ELSE 0
        END AS is_new_session
    FROM events
),
numbered AS (
    SELECT
        *,
        SUM(is_new_session) OVER (PARTITION BY user_id ORDER BY event_time
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session_seq
    FROM flagged
)
SELECT
    -- CONVERTED: Hive concat_ws('-', ...) converted to ARRAY_TO_STRING([...], '-') to preserve NULL-skipping behavior.
    ARRAY_TO_STRING([user_id, CAST(session_seq AS STRING)], '-') AS session_id,
    user_id,
    MIN(event_time)                                               AS session_start,
    MAX(event_time)                                               AS session_end,
    COUNT(*)                                                      AS page_views,
    -- CONVERTED: BigQuery MIN() does not support STRUCT; replaced with ARRAY_AGG(... ORDER BY ... LIMIT 1).
    ARRAY_AGG(
        STRUCT(event_time AS t, page_url AS p)
        ORDER BY event_time ASC, page_url ASC
        LIMIT 1
    )[SAFE_OFFSET(0)].p                                           AS landing_page,
    -- CONVERTED: Hive parse_url(..., 'HOST') converted to NET.HOST(...).
    NET.HOST(MIN(referrer))                                       AS referrer_domain,
    -- TODO(REVIEW): BigQuery does not support MAX() on ARRAY<STRUCT<...>> (or JSON); replaced with ANY_VALUE(qs).
    ANY_VALUE(qs)                                                 AS utm_params,
    -- CONVERTED: Hive collect_list() drops NULLs and returns [] when all inputs are NULL.
    IFNULL(ARRAY_AGG(page_url IGNORE NULLS), ARRAY<STRING>[])     AS pages_visited,
    -- CONVERTED: Kept as DATE (removed CAST(... AS STRING)) to match BigQuery DATE partition column.
    event_date                                                    AS event_date
FROM numbered
GROUP BY user_id, session_seq, event_date;

BEGIN TRANSACTION;

DELETE FROM `{{project}}.analytics.web_sessions`
WHERE event_date IN (SELECT DISTINCT event_date FROM _staged_web_sessions);

INSERT INTO `{{project}}.analytics.web_sessions` (
    session_id,
    user_id,
    session_start,
    session_end,
    page_views,
    landing_page,
    referrer_domain,
    utm_params,
    pages_visited,
    event_date
)
SELECT
    session_id,
    user_id,
    session_start,
    session_end,
    page_views,
    landing_page,
    referrer_domain,
    utm_params,
    pages_visited,
    event_date
FROM _staged_web_sessions;

COMMIT TRANSACTION;