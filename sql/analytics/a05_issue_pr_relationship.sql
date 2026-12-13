-- A5: Issue -> Pull Request relationship at repository level.
-- Note on GH Archive limitation: IssuesEvent and PullRequestEvent payloads do not contain explicit
-- issue-to-PR foreign keys (linking requires parsing free-text bodies/commits omitted to protect privacy/size),
-- so we measure repository-level Issue/PR volume ratio, PR merge rate, and median issue-close & PR-merge durations.
WITH iss AS (
    SELECT
        repo_id,
        max(repo_name) AS repo_name,
        count(DISTINCT issue_id) AS distinct_issues,
        count(DISTINCT CASE WHEN action = 'opened' THEN issue_id END) AS issues_opened,
        count(DISTINCT CASE WHEN action = 'closed' THEN issue_id END) AS issues_closed,
        approx_percentile(
            CASE
                WHEN action = 'closed' AND issue_closed_at IS NOT NULL AND issue_created_at IS NOT NULL
                     AND issue_closed_at >= issue_created_at
                THEN date_diff('minute', issue_created_at, issue_closed_at) / 60.0
            END, 0.5
        ) AS median_issue_close_hours
    FROM lake.curated.issues_events
    WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
      AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
      AND (actor_login IS NULL OR NOT ends_with(lower(actor_login), '[bot]'))
    GROUP BY repo_id
),
prs AS (
    SELECT
        repo_id,
        max(repo_name) AS repo_name,
        count(DISTINCT pr_id) AS distinct_prs,
        count(DISTINCT CASE WHEN action = 'opened' THEN pr_id END) AS prs_opened,
        count(DISTINCT CASE WHEN action = 'closed' AND merged THEN pr_id END) AS prs_merged,
        approx_percentile(
            CASE
                WHEN action = 'closed' AND merged AND pr_merged_at IS NOT NULL AND pr_created_at IS NOT NULL
                     AND pr_merged_at >= pr_created_at
                THEN date_diff('minute', pr_created_at, pr_merged_at) / 60.0
            END, 0.5
        ) AS median_pr_merge_hours
    FROM lake.curated.pull_request_events
    WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
      AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
      AND (actor_login IS NULL OR NOT ends_with(lower(actor_login), '[bot]'))
    GROUP BY repo_id
),
joined AS (
    SELECT
        i.repo_id,
        coalesce(p.repo_name, i.repo_name) AS repo_name,
        i.distinct_issues,
        i.issues_opened,
        i.issues_closed,
        p.distinct_prs,
        p.prs_opened,
        p.prs_merged,
        round(CAST(p.distinct_prs AS DOUBLE) / NULLIF(i.distinct_issues, 0), 2) AS pr_to_issue_ratio,
        round(100.0 * p.prs_merged / NULLIF(p.distinct_prs, 0), 1) AS pr_merge_rate_pct,
        round(i.median_issue_close_hours, 2) AS median_issue_close_hours,
        round(p.median_pr_merge_hours, 2) AS median_pr_merge_hours
    FROM iss i
    JOIN prs p ON i.repo_id = p.repo_id
    WHERE i.distinct_issues >= 20 AND p.distinct_prs >= 20
)
SELECT *
FROM joined
ORDER BY (distinct_issues + distinct_prs) DESC
LIMIT 50;
