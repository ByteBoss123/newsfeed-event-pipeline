-- Data-quality checks on the published Hive-partitioned event table.
-- Each check returns one row: check_name, failing_rows (0 = pass), detail.
-- Run with scripts/run_dq.py, which binds the events glob and the Java outputs.

CREATE OR REPLACE VIEW events AS
SELECT * FROM read_csv('out/events/date=*/hour=*/part-0.csv.gz', hive_partitioning = true, header = true,
                       columns = {'impression_id':'BIGINT','user_id':'BIGINT','event_ts':'BIGINT','news_id':'BIGINT',
                                  'position':'INTEGER','clicked':'INTEGER','category':'VARCHAR'});

CREATE OR REPLACE TABLE manifest AS
SELECT * FROM read_csv('out/events/_MANIFEST.tsv', delim = '\t', header = true, skip = 1,
                       columns = {'partition':'VARCHAR','rows':'BIGINT','sha256':'VARCHAR'});

CREATE OR REPLACE TABLE java_hourly AS
SELECT * FROM read_csv('out/hourly_ctr.csv', header = true);

-- 1. row count reconciles with the manifest the writer committed
SELECT 'row_count_matches_manifest' AS check_name,
       abs((SELECT count(*) FROM events) - (SELECT sum(rows) FROM manifest)) AS failing_rows,
       (SELECT count(*) FROM events)::VARCHAR || ' rows vs manifest ' || (SELECT sum(rows) FROM manifest)::VARCHAR AS detail
UNION ALL
-- 2. per-partition counts match the manifest too
SELECT 'partition_counts_match_manifest',
       count(*), 'partitions with a count mismatch'
FROM (SELECT 'date=' || strftime(date, '%Y-%m-%d') || '/hour=' || lpad(hour::VARCHAR, 2, '0') AS partition, count(*) AS n
      FROM events GROUP BY ALL) e
FULL JOIN manifest m USING (partition)
WHERE e.n IS DISTINCT FROM m.rows
UNION ALL
-- 3. required keys are never null
SELECT 'no_null_keys', count(*), 'rows with a null key'
FROM events WHERE impression_id IS NULL OR user_id IS NULL OR event_ts IS NULL OR news_id IS NULL
UNION ALL
-- 4. click label is binary
SELECT 'clicked_is_binary', count(*), 'rows with clicked not in (0,1)'
FROM events WHERE clicked NOT IN (0, 1)
UNION ALL
-- 5. (impression, slot) is a unique key: no duplicated events
SELECT 'impression_slot_unique', count(*), 'duplicated (impression_id, position) keys'
FROM (SELECT impression_id, position FROM events GROUP BY ALL HAVING count(*) > 1)
UNION ALL
-- 6. slots are contiguous 0..n-1 within each impression
SELECT 'slots_contiguous', count(*), 'impressions with gaps in slot positions'
FROM (SELECT impression_id FROM events GROUP BY ALL HAVING max(position) + 1 <> count(*))
UNION ALL
-- 7. partition columns agree with the event timestamp they were derived from
SELECT 'partition_matches_event_ts', count(*), 'rows filed under the wrong date/hour'
FROM events
WHERE strftime(to_timestamp(event_ts) AT TIME ZONE 'UTC', '%Y-%m-%d') <> strftime(date, '%Y-%m-%d')
   OR hour(to_timestamp(event_ts) AT TIME ZONE 'UTC') <> hour
UNION ALL
-- 8. every slot of an impression carries the impression's single timestamp and user
SELECT 'impression_attributes_consistent', count(*), 'impressions with >1 user or timestamp'
FROM (SELECT impression_id FROM events GROUP BY ALL
      HAVING count(DISTINCT user_id) > 1 OR count(DISTINCT event_ts) > 1)
UNION ALL
-- 9. hourly CTR computed in SQL equals the Java event-time windowed CTR
SELECT 'sql_hourly_ctr_equals_java_windows', count(*), 'hours where SQL and Java disagree'
FROM (SELECT (event_ts // 3600) * 3600 AS window_start_epoch, count(*) AS impressions, sum(clicked) AS clicks
      FROM events GROUP BY ALL) s
FULL JOIN java_hourly j USING (window_start_epoch)
WHERE s.impressions IS DISTINCT FROM j.impressions OR s.clicks IS DISTINCT FROM j.clicks;
