-- Full UTC day, bots included, for reconciliation with G3 ingestion metrics.
SELECT CAST(created_at AS date) AS event_day, type,
       count(*) AS events, count(DISTINCT repo_id) AS active_repos,
       count(DISTINCT actor_id) AS active_actors
FROM lake.curated.events
WHERE created_at >= TIMESTAMP '2024-01-10 00:00:00'
  AND created_at < TIMESTAMP '2024-01-11 00:00:00'
GROUP BY CAST(created_at AS date), type
ORDER BY event_day, events DESC, type;
