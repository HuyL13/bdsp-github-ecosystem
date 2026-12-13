-- A6: Temporal distribution by Day of Week (ISO 1=Mon .. 7=Sun) and Hour of Day (UTC),
-- separating human/non-bot vs bot traffic (full events scan).
SELECT
    'DAY_OF_WEEK' AS bucket_type,
    day_of_week(created_at) AS bucket_num,
    format_datetime(created_at, 'EEE') AS bucket_label,
    count(DISTINCT CAST(created_at AS date)) AS sample_days,
    count(*) AS total_events,
    round(CAST(count(*) AS DOUBLE) / count(DISTINCT CAST(created_at AS date)), 0) AS avg_events_per_day,
    count_if(ends_with(lower(actor_login), '[bot]')) AS bot_events,
    round(100.0 * count_if(ends_with(lower(actor_login), '[bot]')) / count(*), 2) AS bot_pct
FROM lake.curated.events
WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
  AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
GROUP BY day_of_week(created_at), format_datetime(created_at, 'EEE')

UNION ALL

SELECT
    'HOUR_UTC' AS bucket_type,
    hour(created_at) AS bucket_num,
    lpad(CAST(hour(created_at) AS VARCHAR), 2, '0') AS bucket_label,
    count(DISTINCT CAST(created_at AS date)) AS sample_days,
    count(*) AS total_events,
    round(CAST(count(*) AS DOUBLE) / count(DISTINCT CAST(created_at AS date)), 0) AS avg_events_per_day,
    count_if(ends_with(lower(actor_login), '[bot]')) AS bot_events,
    round(100.0 * count_if(ends_with(lower(actor_login), '[bot]')) / count(*), 2) AS bot_pct
FROM lake.curated.events
WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
  AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
GROUP BY hour(created_at)
ORDER BY bucket_type, bucket_num;
