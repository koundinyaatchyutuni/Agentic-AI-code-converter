-- Sessionize raw web clickstream events and load daily session facts.
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;

CREATE TABLE IF NOT EXISTS analytics.web_sessions (
    session_id      STRING,
    user_id         STRING,
    session_start   TIMESTAMP,
    session_end     TIMESTAMP,
    page_views      INT,
    landing_page    STRING,
    referrer_domain STRING,
    utm_params      MAP<STRING, STRING>,
    pages_visited   ARRAY<STRING>
)
PARTITIONED BY (event_date STRING)
STORED AS ORC;

WITH events AS (
    SELECT
        user_id,
        page_url,
        referrer,
        CAST(from_unixtime(event_ts) AS TIMESTAMP)              AS event_time,
        str_to_map(regexp_extract(page_url, '\?(.*)$', 1), '&', '=') AS qs,
        to_date(from_unixtime(event_ts))                        AS event_date
    FROM raw.clickstream_events
    WHERE dt = '${hiveconf:run_date}'
      AND user_id IS NOT NULL
),
flagged AS (
    SELECT
        *,
        CASE
            WHEN unix_timestamp(event_time)
                 - unix_timestamp(LAG(event_time) OVER (PARTITION BY user_id ORDER BY event_time)) > 1800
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
INSERT OVERWRITE TABLE analytics.web_sessions PARTITION (event_date)
SELECT
    concat_ws('-', user_id, CAST(session_seq AS STRING))          AS session_id,
    user_id,
    MIN(event_time)                                               AS session_start,
    MAX(event_time)                                               AS session_end,
    COUNT(*)                                                      AS page_views,
    MIN(named_struct('t', event_time, 'p', page_url)).p           AS landing_page,
    parse_url(MIN(referrer), 'HOST')                              AS referrer_domain,
    MAX(qs)                                                       AS utm_params,
    collect_list(page_url)                                        AS pages_visited,
    CAST(event_date AS STRING)                                    AS event_date
FROM numbered
GROUP BY user_id, session_seq, event_date;
