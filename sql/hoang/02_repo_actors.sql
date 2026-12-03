-- Actor activity, not verified commit authorship. Exclude documented [bot] logins.
SELECT repo_id, max(repo_name) AS repo_name,
       count(*) AS events, count(DISTINCT actor_id) AS active_actors
FROM lake.curated.events
WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
  AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
  AND (actor_login IS NULL OR NOT ends_with(lower(actor_login), '[bot]'))
GROUP BY repo_id
ORDER BY active_actors DESC, events DESC, repo_id
LIMIT 50;
