-- Deduplicate lifecycle events by repo_id + pr_id.
-- Bot filter applies to event actors, not PR authors.
WITH merged_prs AS (
    SELECT repo_id, pr_id, max(repo_name) AS repo_name
    FROM lake.curated.pull_request_events
    WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
      AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
      AND action = 'closed' AND merged = true AND pr_id IS NOT NULL
      AND (actor_login IS NULL OR NOT ends_with(lower(actor_login), '[bot]'))
    GROUP BY repo_id, pr_id
)
SELECT repo_id, max(repo_name) AS repo_name, count(*) AS merged_prs
FROM merged_prs
GROUP BY repo_id
ORDER BY merged_prs DESC, repo_id
LIMIT 50;
