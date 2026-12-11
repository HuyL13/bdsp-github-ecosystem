-- A1: Event volume by type, active repos, and active actors per day (full events table scan).
SELECT
    CAST(created_at AS date) AS event_day,
    type,
    count(*) AS events,
    count(DISTINCT repo_id) AS active_repos,
    count(DISTINCT actor_id) AS active_actors
FROM lake.curated.events
WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
  AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
GROUP BY CAST(created_at AS date), type
ORDER BY event_day, events DESC, type;
