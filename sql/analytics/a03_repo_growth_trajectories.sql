-- A3: Repository growth trajectories across sample days for the top 20 non-bot-active repositories.
WITH filtered AS (
    SELECT
        repo_id,
        repo_name,
        CAST(created_at AS date) AS event_day,
        actor_id,
        type
    FROM lake.curated.events
    WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
      AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
      AND (actor_login IS NULL OR NOT ends_with(lower(actor_login), '[bot]'))
),
top_repos AS (
    SELECT
        repo_id,
        max(repo_name) AS repo_name,
        count(*) AS total_events,
        count(DISTINCT actor_id) AS total_actors
    FROM filtered
    GROUP BY repo_id
    ORDER BY total_actors DESC, total_events DESC
    LIMIT 20
)
SELECT
    t.repo_id,
    t.repo_name,
    f.event_day,
    count(*) AS day_events,
    count(DISTINCT f.actor_id) AS day_actors,
    count_if(f.type = 'PushEvent') AS day_pushes,
    count_if(f.type = 'WatchEvent') AS day_stars,
    count_if(f.type = 'PullRequestEvent') AS day_prs
FROM filtered f
JOIN top_repos t ON f.repo_id = t.repo_id
GROUP BY t.repo_id, t.repo_name, t.total_actors, f.event_day
ORDER BY t.total_actors DESC, t.repo_id, f.event_day;
