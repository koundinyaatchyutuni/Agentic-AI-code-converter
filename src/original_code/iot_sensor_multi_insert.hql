-- Parse IoT sensor JSON from an external landing table and fan out with a multi-insert.
CREATE EXTERNAL TABLE IF NOT EXISTS landing.iot_raw (
    line STRING
)
PARTITIONED BY (ingest_date STRING, ingest_hour STRING)
ROW FORMAT DELIMITED LINES TERMINATED BY '\n'
STORED AS TEXTFILE
LOCATION 'hdfs:///data/landing/iot/';

MSCK REPAIR TABLE landing.iot_raw;
ALTER TABLE landing.iot_raw ADD IF NOT EXISTS PARTITION (ingest_date = '${hiveconf:run_date}', ingest_hour = '00');

FROM (
    SELECT
        j.device_id,
        j.site,
        CAST(j.ts AS BIGINT)                                   AS ts_epoch_ms,
        CAST(j.temp_c AS DECIMAL(6,2))                         AS temp_c,
        CAST(j.humidity AS DECIMAL(5,2))                       AS humidity,
        CAST(j.battery AS INT)                                 AS battery_pct,
        from_unixtime(CAST(j.ts AS BIGINT) DIV 1000, 'yyyy-MM-dd HH:00:00') AS reading_hour,
        r.ingest_date
    FROM landing.iot_raw r
    LATERAL VIEW json_tuple(r.line, 'device_id', 'site', 'ts', 'temp_c', 'humidity', 'battery') j
        AS device_id, site, ts, temp_c, humidity, battery
    WHERE r.ingest_date = '${hiveconf:run_date}'
      AND r.line RLIKE '^\\{.*\\}$'
) parsed

INSERT OVERWRITE TABLE iot.sensor_readings PARTITION (reading_date)
SELECT device_id, site, ts_epoch_ms, temp_c, humidity, battery_pct, reading_hour,
       substr(reading_hour, 1, 10) AS reading_date
WHERE temp_c IS NOT NULL

INSERT OVERWRITE TABLE iot.sensor_hourly_agg PARTITION (reading_date = '${hiveconf:run_date}')
SELECT site, reading_hour,
       COUNT(DISTINCT device_id)                       AS active_devices,
       AVG(temp_c)                                     AS avg_temp_c,
       stddev_pop(temp_c)                              AS stddev_temp_c,
       MAX(humidity)                                   AS max_humidity,
       sort_array(collect_set(device_id))              AS devices
GROUP BY site, reading_hour

INSERT OVERWRITE DIRECTORY '/exports/iot/low_battery/${hiveconf:run_date}'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
SELECT device_id, site, MIN(battery_pct) AS min_battery
WHERE battery_pct < 15
GROUP BY device_id, site;
