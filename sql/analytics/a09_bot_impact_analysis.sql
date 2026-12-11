-- A9: Bot activity share (overall & by event type) AND direct impact of bot filtering on A4 (Gini & Top 1% share).
WITH tagged AS (
    SELECT
        actor_id,
        type,
        (actor_login IS NOT NULL AND ends_with(lower(actor_login), '[bot]')) AS is_bot
    FROM lake.curated.events
    WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
      AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
      AND actor_id IS NOT NULL
),
bot_by_type AS (
    SELECT
        'BOT_SHARE' AS section,
        type AS scope,
        count(*) AS total_events,
        count_if(is_bot) AS bot_events,
        round(100.0 * count_if(is_bot) / count(*), 2) AS bot_pct,
        CAST(NULL AS DOUBLE) AS gini,
        CAST(NULL AS DOUBLE) AS top_1pct_share_pct
    FROM tagged
    GROUP BY type
    UNION ALL
    SELECT
        'BOT_SHARE',
        'ALL_EVENTS',
        count(*),
        count_if(is_bot),
        round(100.0 * count_if(is_bot) / count(*), 2),
        CAST(NULL AS DOUBLE),
        CAST(NULL AS DOUBLE)
    FROM tagged
),
actor_pop AS (
    SELECT 'WITH_BOTS' AS pop, actor_id, count(*) AS ev FROM tagged GROUP BY actor_id
    UNION ALL
    SELECT 'WITHOUT_BOTS' AS pop, actor_id, count(*) AS ev FROM tagged WHERE NOT is_bot GROUP BY actor_id
),
ranked AS (
    SELECT
        pop, ev,
        row_number() OVER (PARTITION BY pop ORDER BY ev ASC, actor_id ASC) AS rank_asc,
        row_number() OVER (PARTITION BY pop ORDER BY ev DESC, actor_id ASC) AS rank_desc,
        count(*) OVER (PARTITION BY pop) AS n_actors,
        sum(ev) OVER (PARTITION BY pop) AS total_events
    FROM actor_pop
),
gini_cmp AS (
    SELECT
        'GINI_IMPACT' AS section,
        pop AS scope,
        max(total_events) AS total_events,
        max(n_actors) AS bot_events,
        CAST(NULL AS DOUBLE) AS bot_pct,
        round(
            (2.0 * sum(CAST(rank_asc AS DOUBLE) * CAST(ev AS DOUBLE))) / (CAST(max(n_actors) AS DOUBLE) * CAST(max(total_events) AS DOUBLE))
            - (CAST(max(n_actors) + 1 AS DOUBLE) / CAST(max(n_actors) AS DOUBLE)),
            4
        ) AS gini,
        round(100.0 * sum(CASE WHEN rank_desc <= greatest(1, CAST(ceil(n_actors * 0.01) AS BIGINT)) THEN ev ELSE 0 END) / max(total_events), 2) AS top_1pct_share_pct
    FROM ranked
    GROUP BY pop
)
SELECT * FROM bot_by_type
UNION ALL
SELECT * FROM gini_cmp
ORDER BY section, total_events DESC;
