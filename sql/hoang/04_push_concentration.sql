-- Minimum non-bot actors initiating >=50% of observed pushes, per repo.
-- Only repos with >=3 actors and >=20 pushes in the selected interval.
-- Actor IDs survive login renames; this is not a verified project bus factor.
WITH actor_pushes AS (
    SELECT repo_id, max(repo_name) AS repo_name, actor_id, count(*) AS pushes
    FROM lake.curated.events
    WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
      AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
      AND type = 'PushEvent' AND actor_id IS NOT NULL
      AND (actor_login IS NULL OR NOT ends_with(lower(actor_login), '[bot]'))
    GROUP BY repo_id, actor_id
), ranked AS (
    SELECT *, row_number() OVER (PARTITION BY repo_id ORDER BY pushes DESC, actor_id) AS actor_rank,
           sum(pushes) OVER (PARTITION BY repo_id) AS total_pushes,
           count(*) OVER (PARTITION BY repo_id) AS actors,
           sum(pushes) OVER (PARTITION BY repo_id ORDER BY pushes DESC, actor_id
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_pushes
    FROM actor_pushes
)
SELECT repo_id, max(repo_name) AS repo_name,
       max(total_pushes) AS total_pushes, max(actors) AS actors,
       min(CASE WHEN cumulative_pushes * 2 >= total_pushes THEN actor_rank END) AS actors_for_half_pushes
FROM ranked
GROUP BY repo_id
HAVING max(total_pushes) >= 20 AND max(actors) >= 3
ORDER BY total_pushes DESC, repo_id
LIMIT 50;
