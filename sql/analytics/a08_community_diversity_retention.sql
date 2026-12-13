-- A8: Custom Community Metric — Contributor Diversity (Normalized Shannon Entropy) & Repeat Retention.
-- Motivation: Raw event counts confuse single-maintainer/CI-heavy repos with healthy multi-contributor communities.
-- Formulas (non-bot, repos with >= 100 events and >= 10 distinct actors):
--   1. Normalized Shannon Entropy (Contributor Diversity Index, CDI in [0, 1]):
--        CDI = -SUM(p_i * ln(p_i)) / ln(K), where p_i = actor_events / repo_events, K = unique actors.
--        CDI -> 1.0 means balanced participation across contributors; CDI -> 0 means dominated by 1 actor.
--   2. Repeat Actor Retention Rate (%):
--        retention_pct = 100 * (actors active on >= 2 distinct sample days in the repo) / K.
WITH actor_repo AS (
    SELECT
        repo_id,
        max(repo_name) AS repo_name,
        actor_id,
        count(*) AS actor_events,
        count(DISTINCT CAST(created_at AS date)) AS active_days
    FROM lake.curated.events
    WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
      AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
      AND actor_id IS NOT NULL
      AND (actor_login IS NULL OR NOT ends_with(lower(actor_login), '[bot]'))
    GROUP BY repo_id, actor_id
),
repo_totals AS (
    SELECT
        repo_id,
        max(repo_name) AS repo_name,
        count(*) AS unique_actors,
        sum(actor_events) AS total_events,
        count_if(active_days >= 2) AS repeat_actors
    FROM actor_repo
    GROUP BY repo_id
    HAVING sum(actor_events) >= 500 AND count(*) >= 20
),
entropy AS (
    SELECT
        a.repo_id,
        r.repo_name,
        r.total_events,
        r.unique_actors,
        r.repeat_actors,
        round(100.0 * r.repeat_actors / r.unique_actors, 2) AS repeat_retention_pct,
        round(
            -sum((CAST(a.actor_events AS DOUBLE) / r.total_events) * ln(CAST(a.actor_events AS DOUBLE) / r.total_events))
            / ln(CAST(r.unique_actors AS DOUBLE)),
            4
        ) AS contributor_diversity_cdi
    FROM actor_repo a
    JOIN repo_totals r ON a.repo_id = r.repo_id
    GROUP BY a.repo_id, r.repo_name, r.total_events, r.unique_actors, r.repeat_actors
)
SELECT
    repo_id, repo_name, total_events, unique_actors, repeat_actors,
    repeat_retention_pct, contributor_diversity_cdi,
    round(contributor_diversity_cdi * (repeat_retention_pct / 100.0), 4) AS community_health_score
FROM entropy
ORDER BY total_events DESC
LIMIT 50;
