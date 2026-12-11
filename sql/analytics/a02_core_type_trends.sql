-- A2: Daily unique contributors (total & non-bot) and core activity trends (Push, Issues, PR, Fork).
SELECT
    CAST(created_at AS date) AS event_day,
    count(*) AS total_events,
    count(DISTINCT actor_id) AS unique_contributors_all,
    count(DISTINCT CASE
        WHEN actor_login IS NULL OR NOT ends_with(lower(actor_login), '[bot]') THEN actor_id
    END) AS unique_contributors_non_bot,
    count(DISTINCT repo_id) AS active_repos,
    count_if(type = 'PushEvent') AS push_events,
    count_if(type = 'IssuesEvent') AS issues_events,
    count_if(type = 'PullRequestEvent') AS pr_events,
    count_if(type = 'ForkEvent') AS fork_events,
    count_if(type = 'WatchEvent') AS watch_events
FROM lake.curated.events
WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
  AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
GROUP BY CAST(created_at AS date)
ORDER BY event_day;
