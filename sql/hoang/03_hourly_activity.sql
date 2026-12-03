-- Report bot and unknown login counts alongside the unfiltered population.
SELECT date_trunc('hour', created_at) AS hour_utc, type, count(*) AS events,
       count_if(ends_with(lower(actor_login), '[bot]')) AS bot_events,
       count_if(actor_login IS NULL) AS unknown_login_events
FROM lake.curated.events
WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
  AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
GROUP BY date_trunc('hour', created_at), type
ORDER BY hour_utc, type;
