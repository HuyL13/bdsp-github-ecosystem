-- Compare the exact same UTC population as the default Spark benchmark (bots included).
SELECT count(*) = count(DISTINCT id) AS unique_ids,
       count(*) AS events, count(DISTINCT repo_id) AS repos,
       count(DISTINCT actor_id) AS actors,
       (SELECT count(*) FROM (
           SELECT repo_id, date_trunc('month', created_at) AS event_month
           FROM lake.curated.events
           WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
             AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
           GROUP BY repo_id, date_trunc('month', created_at)
       ) groups_by_month) AS repo_month_groups
FROM lake.curated.events
WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
  AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00';
