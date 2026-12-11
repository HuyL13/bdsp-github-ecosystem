-- A4: Contributor concentration — exact Gini coefficient and Top 1% / 5% / 10% actor share
-- computed overall and per major event type (non-bot actors).
-- Gini formula for ascending sorted counts x_1 <= ... <= x_N:
--   G = (2 * SUM(rank_asc * x_i)) / (N * SUM(x_i)) - (N + 1) / N
WITH base AS (
    SELECT
        actor_id,
        type
    FROM lake.curated.events
    WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
      AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
      AND actor_id IS NOT NULL
      AND (actor_login IS NULL OR NOT ends_with(lower(actor_login), '[bot]'))
),
by_scope AS (
    SELECT 'ALL_EVENTS' AS scope, actor_id, count(*) AS ev
    FROM base
    GROUP BY actor_id
    UNION ALL
    SELECT type AS scope, actor_id, count(*) AS ev
    FROM base
    WHERE type IN ('PushEvent', 'PullRequestEvent', 'IssuesEvent', 'WatchEvent', 'IssueCommentEvent', 'ForkEvent')
    GROUP BY type, actor_id
),
ranked AS (
    SELECT
        scope,
        ev,
        row_number() OVER (PARTITION BY scope ORDER BY ev ASC, actor_id ASC) AS rank_asc,
        row_number() OVER (PARTITION BY scope ORDER BY ev DESC, actor_id ASC) AS rank_desc,
        count(*) OVER (PARTITION BY scope) AS n_actors,
        sum(ev) OVER (PARTITION BY scope) AS total_events
    FROM by_scope
)
SELECT
    scope,
    max(n_actors) AS unique_actors,
    max(total_events) AS total_events,
    round(
        (2.0 * sum(CAST(rank_asc AS DOUBLE) * CAST(ev AS DOUBLE))) / (CAST(max(n_actors) AS DOUBLE) * CAST(max(total_events) AS DOUBLE))
        - (CAST(max(n_actors) + 1 AS DOUBLE) / CAST(max(n_actors) AS DOUBLE)),
        4
    ) AS gini,
    round(100.0 * sum(CASE WHEN rank_desc <= greatest(1, CAST(ceil(n_actors * 0.01) AS BIGINT)) THEN ev ELSE 0 END) / max(total_events), 2) AS top_1pct_share_pct,
    round(100.0 * sum(CASE WHEN rank_desc <= greatest(1, CAST(ceil(n_actors * 0.05) AS BIGINT)) THEN ev ELSE 0 END) / max(total_events), 2) AS top_5pct_share_pct,
    round(100.0 * sum(CASE WHEN rank_desc <= greatest(1, CAST(ceil(n_actors * 0.10) AS BIGINT)) THEN ev ELSE 0 END) / max(total_events), 2) AS top_10pct_share_pct,
    max(ev) AS max_events_single_actor
FROM ranked
GROUP BY scope
ORDER BY total_events DESC;
