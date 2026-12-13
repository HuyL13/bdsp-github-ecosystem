"""Compute exact 30-day analytics A1..A9 on lake.curated.* and materialize lake.gold.* Iceberg tables.

Spark handles high-cardinality exact COUNT(DISTINCT) and multi-key GROUP BY across 147M events
with disk-spilling shuffle (where single-worker Trino hits its per-node RAM limit).
Outputs JSON-lines markers `GOLD_CSV <table_name> <json_row>` so results are captured cleanly to CSV,
and writes all 9 Iceberg tables under `lake.gold.*` for fast interactive Superset dashboards via Trino.
"""
import json
import time

from bdsp_spark import get_spark

START = "2024-01-10 00:00:00"
END = "2024-12-25 00:00:00"

QUERIES = {
    "a01_volume_by_day_type": f"""
        SELECT
            CAST(created_at AS DATE) AS event_day,
            type,
            COUNT(*) AS events,
            COUNT(DISTINCT repo_id) AS active_repos,
            COUNT(DISTINCT actor_id) AS active_actors
        FROM lake.curated.events
        WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}'
        GROUP BY CAST(created_at AS DATE), type
        ORDER BY event_day, events DESC, type
    """,
    "a02_core_type_trends": f"""
        SELECT
            CAST(created_at AS DATE) AS event_day,
            COUNT(*) AS total_events,
            COUNT(DISTINCT actor_id) AS unique_contributors_all,
            COUNT(DISTINCT CASE WHEN actor_login IS NULL OR NOT LOWER(actor_login) LIKE '%[bot]' THEN actor_id END) AS unique_contributors_non_bot,
            COUNT(DISTINCT repo_id) AS active_repos,
            SUM(CASE WHEN type = 'PushEvent' THEN 1 ELSE 0 END) AS push_events,
            SUM(CASE WHEN type = 'IssuesEvent' THEN 1 ELSE 0 END) AS issues_events,
            SUM(CASE WHEN type = 'PullRequestEvent' THEN 1 ELSE 0 END) AS pr_events,
            SUM(CASE WHEN type = 'ForkEvent' THEN 1 ELSE 0 END) AS fork_events,
            SUM(CASE WHEN type = 'WatchEvent' THEN 1 ELSE 0 END) AS watch_events
        FROM lake.curated.events
        WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}'
        GROUP BY CAST(created_at AS DATE)
        ORDER BY event_day
    """,
    "a03_repo_growth_trajectories": f"""
        WITH filtered AS (
            SELECT repo_id, repo_name, CAST(created_at AS DATE) AS event_day, actor_id, type
            FROM lake.curated.events
            WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}'
              AND (actor_login IS NULL OR NOT LOWER(actor_login) LIKE '%[bot]')
        ),
        top_repos AS (
            SELECT repo_id, MAX(repo_name) AS repo_name, COUNT(*) AS total_events, COUNT(DISTINCT actor_id) AS total_actors
            FROM filtered
            GROUP BY repo_id
            ORDER BY total_actors DESC, total_events DESC
            LIMIT 20
        )
        SELECT
            t.repo_id, t.repo_name, f.event_day,
            COUNT(*) AS day_events,
            COUNT(DISTINCT f.actor_id) AS day_actors,
            SUM(CASE WHEN f.type = 'PushEvent' THEN 1 ELSE 0 END) AS day_pushes,
            SUM(CASE WHEN f.type = 'WatchEvent' THEN 1 ELSE 0 END) AS day_stars,
            SUM(CASE WHEN f.type = 'PullRequestEvent' THEN 1 ELSE 0 END) AS day_prs
        FROM filtered f
        JOIN top_repos t ON f.repo_id = t.repo_id
        GROUP BY t.repo_id, t.repo_name, t.total_actors, f.event_day
        ORDER BY t.total_actors DESC, t.repo_id, f.event_day
    """,
    "a04_contributor_gini_concentration": f"""
        WITH base AS (
            SELECT actor_id, type
            FROM lake.curated.events
            WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}'
              AND actor_id IS NOT NULL
              AND (actor_login IS NULL OR NOT LOWER(actor_login) LIKE '%[bot]')
        ),
        by_scope AS (
            SELECT 'ALL_EVENTS' AS scope, actor_id, COUNT(*) AS ev FROM base GROUP BY actor_id
            UNION ALL
            SELECT type AS scope, actor_id, COUNT(*) AS ev FROM base
            WHERE type IN ('PushEvent', 'PullRequestEvent', 'IssuesEvent', 'WatchEvent', 'IssueCommentEvent', 'ForkEvent')
            GROUP BY type, actor_id
        ),
        ranked AS (
            SELECT scope, ev,
                   ROW_NUMBER() OVER (PARTITION BY scope ORDER BY ev ASC, actor_id ASC) AS rank_asc,
                   ROW_NUMBER() OVER (PARTITION BY scope ORDER BY ev DESC, actor_id ASC) AS rank_desc,
                   COUNT(*) OVER (PARTITION BY scope) AS n_actors,
                   SUM(ev) OVER (PARTITION BY scope) AS total_events
            FROM by_scope
        )
        SELECT
            scope,
            MAX(n_actors) AS unique_actors,
            MAX(total_events) AS total_events,
            ROUND((2.0 * SUM(CAST(rank_asc AS DOUBLE) * CAST(ev AS DOUBLE))) / (CAST(MAX(n_actors) AS DOUBLE) * CAST(MAX(total_events) AS DOUBLE))
                  - (CAST(MAX(n_actors) + 1 AS DOUBLE) / CAST(MAX(n_actors) AS DOUBLE)), 4) AS gini,
            ROUND(100.0 * SUM(CASE WHEN rank_desc <= GREATEST(1, CAST(CEIL(n_actors * 0.01) AS BIGINT)) THEN ev ELSE 0 END) / MAX(total_events), 2) AS top_1pct_share_pct,
            ROUND(100.0 * SUM(CASE WHEN rank_desc <= GREATEST(1, CAST(CEIL(n_actors * 0.05) AS BIGINT)) THEN ev ELSE 0 END) / MAX(total_events), 2) AS top_5pct_share_pct,
            ROUND(100.0 * SUM(CASE WHEN rank_desc <= GREATEST(1, CAST(CEIL(n_actors * 0.10) AS BIGINT)) THEN ev ELSE 0 END) / MAX(total_events), 2) AS top_10pct_share_pct,
            MAX(ev) AS max_events_single_actor
        FROM ranked
        GROUP BY scope
        ORDER BY total_events DESC
    """,
    "a05_issue_pr_relationship": f"""
        WITH iss AS (
            SELECT
                repo_id, MAX(repo_name) AS repo_name,
                COUNT(DISTINCT issue_id) AS distinct_issues,
                COUNT(DISTINCT CASE WHEN action = 'opened' THEN issue_id END) AS issues_opened,
                COUNT(DISTINCT CASE WHEN action = 'closed' THEN issue_id END) AS issues_closed,
                PERCENTILE_APPROX(
                    CASE WHEN action = 'closed' AND issue_closed_at IS NOT NULL AND issue_created_at IS NOT NULL AND issue_closed_at >= issue_created_at
                         THEN (UNIX_TIMESTAMP(issue_closed_at) - UNIX_TIMESTAMP(issue_created_at)) / 3600.0 END, 0.5
                ) AS median_issue_close_hours
            FROM lake.curated.issues_events
            WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}'
              AND (actor_login IS NULL OR NOT LOWER(actor_login) LIKE '%[bot]')
            GROUP BY repo_id
        ),
        prs AS (
            SELECT
                repo_id, MAX(repo_name) AS repo_name,
                COUNT(DISTINCT pr_id) AS distinct_prs,
                COUNT(DISTINCT CASE WHEN action = 'opened' THEN pr_id END) AS prs_opened,
                COUNT(DISTINCT CASE WHEN action = 'closed' AND merged THEN pr_id END) AS prs_merged,
                PERCENTILE_APPROX(
                    CASE WHEN action = 'closed' AND merged AND pr_merged_at IS NOT NULL AND pr_created_at IS NOT NULL AND pr_merged_at >= pr_created_at
                         THEN (UNIX_TIMESTAMP(pr_merged_at) - UNIX_TIMESTAMP(pr_created_at)) / 3600.0 END, 0.5
                ) AS median_pr_merge_hours
            FROM lake.curated.pull_request_events
            WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}'
              AND (actor_login IS NULL OR NOT LOWER(actor_login) LIKE '%[bot]')
            GROUP BY repo_id
        )
        SELECT
            i.repo_id, COALESCE(p.repo_name, i.repo_name) AS repo_name,
            i.distinct_issues, i.issues_opened, i.issues_closed,
            p.distinct_prs, p.prs_opened, p.prs_merged,
            ROUND(CAST(p.distinct_prs AS DOUBLE) / NULLIF(i.distinct_issues, 0), 2) AS pr_to_issue_ratio,
            ROUND(100.0 * p.prs_merged / NULLIF(p.distinct_prs, 0), 1) AS pr_merge_rate_pct,
            ROUND(i.median_issue_close_hours, 2) AS median_issue_close_hours,
            ROUND(p.median_pr_merge_hours, 2) AS median_pr_merge_hours
        FROM iss i
        JOIN prs p ON i.repo_id = p.repo_id
        WHERE i.distinct_issues >= 20 AND p.distinct_prs >= 20
        ORDER BY (i.distinct_issues + p.distinct_prs) DESC
        LIMIT 50
    """,
    "a06_temporal_hour_and_dow": f"""
        SELECT
            'DAY_OF_WEEK' AS bucket_type,
            ((DAYOFWEEK(created_at) + 5) % 7) + 1 AS bucket_num,
            DATE_FORMAT(created_at, 'EEE') AS bucket_label,
            COUNT(DISTINCT CAST(created_at AS DATE)) AS sample_days,
            COUNT(*) AS total_events,
            ROUND(CAST(COUNT(*) AS DOUBLE) / COUNT(DISTINCT CAST(created_at AS DATE)), 0) AS avg_events_per_day,
            SUM(CASE WHEN LOWER(actor_login) LIKE '%[bot]' THEN 1 ELSE 0 END) AS bot_events,
            ROUND(100.0 * SUM(CASE WHEN LOWER(actor_login) LIKE '%[bot]' THEN 1 ELSE 0 END) / COUNT(*), 2) AS bot_pct
        FROM lake.curated.events
        WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}'
        GROUP BY ((DAYOFWEEK(created_at) + 5) % 7) + 1, DATE_FORMAT(created_at, 'EEE')
        UNION ALL
        SELECT
            'HOUR_UTC' AS bucket_type,
            HOUR(created_at) AS bucket_num,
            LPAD(CAST(HOUR(created_at) AS STRING), 2, '0') AS bucket_label,
            COUNT(DISTINCT CAST(created_at AS DATE)) AS sample_days,
            COUNT(*) AS total_events,
            ROUND(CAST(COUNT(*) AS DOUBLE) / COUNT(DISTINCT CAST(created_at AS DATE)), 0) AS avg_events_per_day,
            SUM(CASE WHEN LOWER(actor_login) LIKE '%[bot]' THEN 1 ELSE 0 END) AS bot_events,
            ROUND(100.0 * SUM(CASE WHEN LOWER(actor_login) LIKE '%[bot]' THEN 1 ELSE 0 END) / COUNT(*), 2) AS bot_pct
        FROM lake.curated.events
        WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}'
        GROUP BY HOUR(created_at)
        ORDER BY bucket_type, bucket_num
    """,
    "a07_anomalous_repo_growth": f"""
        WITH daily AS (
            SELECT
                repo_id, MAX(repo_name) AS repo_name, CAST(created_at AS DATE) AS event_day,
                COUNT(*) AS day_events,
                COUNT(DISTINCT actor_id) AS day_actors,
                SUM(CASE WHEN type = 'WatchEvent' THEN 1 ELSE 0 END) AS day_stars,
                SUM(CASE WHEN type = 'PushEvent' THEN 1 ELSE 0 END) AS day_pushes
            FROM lake.curated.events
            WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}'
              AND (actor_login IS NULL OR NOT LOWER(actor_login) LIKE '%[bot]')
            GROUP BY repo_id, CAST(created_at AS DATE)
        ),
        with_prior AS (
            SELECT
                repo_id, repo_name, event_day, day_events, day_actors, day_stars, day_pushes,
                COUNT(*) OVER (PARTITION BY repo_id ORDER BY event_day ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_days,
                AVG(CAST(day_events AS DOUBLE)) OVER (PARTITION BY repo_id ORDER BY event_day ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_avg_events
            FROM daily
        ),
        spikes AS (
            SELECT
                repo_id, repo_name, event_day AS peak_day, day_events AS peak_events,
                day_actors AS peak_actors, day_stars AS peak_stars, day_pushes AS peak_pushes,
                prior_days, ROUND(prior_avg_events, 1) AS prior_avg_events,
                ROUND(day_events / prior_avg_events, 2) AS spike_ratio,
                ROW_NUMBER() OVER (PARTITION BY repo_id ORDER BY day_events / prior_avg_events DESC, day_events DESC) AS rn
            FROM with_prior
            WHERE prior_days >= 5 AND prior_avg_events >= 10 AND day_events >= 200 AND day_actors >= 30
        )
        SELECT repo_id, repo_name, peak_day, peak_events, peak_actors, peak_stars, peak_pushes,
               prior_days, prior_avg_events, spike_ratio
        FROM spikes WHERE rn = 1
        ORDER BY spike_ratio DESC, peak_events DESC
        LIMIT 50
    """,
    "a08_community_diversity_retention": f"""
        WITH actor_repo AS (
            SELECT
                repo_id, MAX(repo_name) AS repo_name, actor_id,
                COUNT(*) AS actor_events,
                COUNT(DISTINCT CAST(created_at AS DATE)) AS active_days
            FROM lake.curated.events
            WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}'
              AND actor_id IS NOT NULL
              AND (actor_login IS NULL OR NOT LOWER(actor_login) LIKE '%[bot]')
            GROUP BY repo_id, actor_id
        ),
        repo_totals AS (
            SELECT
                repo_id, MAX(repo_name) AS repo_name,
                COUNT(*) AS unique_actors,
                SUM(actor_events) AS total_events,
                SUM(CASE WHEN active_days >= 2 THEN 1 ELSE 0 END) AS repeat_actors
            FROM actor_repo
            GROUP BY repo_id
            HAVING SUM(actor_events) >= 500 AND COUNT(*) >= 20
        ),
        entropy AS (
            SELECT
                a.repo_id, r.repo_name, r.total_events, r.unique_actors, r.repeat_actors,
                ROUND(100.0 * r.repeat_actors / r.unique_actors, 2) AS repeat_retention_pct,
                ROUND(-SUM((CAST(a.actor_events AS DOUBLE) / r.total_events) * LN(CAST(a.actor_events AS DOUBLE) / r.total_events))
                      / LN(CAST(r.unique_actors AS DOUBLE)), 4) AS contributor_diversity_cdi
            FROM actor_repo a
            JOIN repo_totals r ON a.repo_id = r.repo_id
            GROUP BY a.repo_id, r.repo_name, r.total_events, r.unique_actors, r.repeat_actors
        )
        SELECT
            repo_id, repo_name, total_events, unique_actors, repeat_actors,
            repeat_retention_pct, contributor_diversity_cdi,
            ROUND(contributor_diversity_cdi * (repeat_retention_pct / 100.0), 4) AS community_health_score
        FROM entropy
        ORDER BY total_events DESC
        LIMIT 50
    """,
    "a09_bot_impact_analysis": f"""
        WITH tagged AS (
            SELECT actor_id, type,
                   (actor_login IS NOT NULL AND LOWER(actor_login) LIKE '%[bot]') AS is_bot
            FROM lake.curated.events
            WHERE created_at >= TIMESTAMP '{START}' AND created_at < TIMESTAMP '{END}' AND actor_id IS NOT NULL
        ),
        bot_by_type AS (
            SELECT 'BOT_SHARE' AS section, type AS scope, COUNT(*) AS total_events,
                   SUM(CASE WHEN is_bot THEN 1 ELSE 0 END) AS bot_events,
                   ROUND(100.0 * SUM(CASE WHEN is_bot THEN 1 ELSE 0 END) / COUNT(*), 2) AS bot_pct,
                   CAST(NULL AS DOUBLE) AS gini, CAST(NULL AS DOUBLE) AS top_1pct_share_pct
            FROM tagged GROUP BY type
            UNION ALL
            SELECT 'BOT_SHARE', 'ALL_EVENTS', COUNT(*),
                   SUM(CASE WHEN is_bot THEN 1 ELSE 0 END),
                   ROUND(100.0 * SUM(CASE WHEN is_bot THEN 1 ELSE 0 END) / COUNT(*), 2),
                   CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE)
            FROM tagged
        ),
        actor_pop AS (
            SELECT 'WITH_BOTS' AS pop, actor_id, COUNT(*) AS ev FROM tagged GROUP BY actor_id
            UNION ALL
            SELECT 'WITHOUT_BOTS' AS pop, actor_id, COUNT(*) AS ev FROM tagged WHERE NOT is_bot GROUP BY actor_id
        ),
        ranked AS (
            SELECT pop, ev,
                   ROW_NUMBER() OVER (PARTITION BY pop ORDER BY ev ASC, actor_id ASC) AS rank_asc,
                   ROW_NUMBER() OVER (PARTITION BY pop ORDER BY ev DESC, actor_id ASC) AS rank_desc,
                   COUNT(*) OVER (PARTITION BY pop) AS n_actors,
                   SUM(ev) OVER (PARTITION BY pop) AS total_events
            FROM actor_pop
        ),
        gini_cmp AS (
            SELECT 'GINI_IMPACT' AS section, pop AS scope,
                   MAX(total_events) AS total_events, MAX(n_actors) AS bot_events,
                   CAST(NULL AS DOUBLE) AS bot_pct,
                   ROUND((2.0 * SUM(CAST(rank_asc AS DOUBLE) * CAST(ev AS DOUBLE))) / (CAST(MAX(n_actors) AS DOUBLE) * CAST(MAX(total_events) AS DOUBLE))
                         - (CAST(MAX(n_actors) + 1 AS DOUBLE) / CAST(MAX(n_actors) AS DOUBLE)), 4) AS gini,
                   ROUND(100.0 * SUM(CASE WHEN rank_desc <= GREATEST(1, CAST(CEIL(n_actors * 0.01) AS BIGINT)) THEN ev ELSE 0 END) / MAX(total_events), 2) AS top_1pct_share_pct
            FROM ranked GROUP BY pop
        )
        SELECT * FROM bot_by_type UNION ALL SELECT * FROM gini_cmp ORDER BY section, total_events DESC
    """,
}


def main():
    spark = get_spark("analytics-a1-a9-gold")
    spark.sparkContext.setLogLevel("WARN")
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
        for name, sql in QUERIES.items():
            t0 = time.perf_counter()
            df = spark.sql(sql)
            spark.sql(f"DROP TABLE IF EXISTS lake.gold.{name}")
            df.coalesce(1).writeTo(f"lake.gold.{name}").create()
            rows = spark.table(f"lake.gold.{name}").collect()
            elapsed = round(time.perf_counter() - t0, 2)
            print(f"GOLD_META {json.dumps({'table': name, 'seconds': elapsed, 'rows': len(rows)})}", flush=True)
            for r in rows:
                d = {k: (str(v) if not isinstance(v, (int, float, bool, type(None))) else v) for k, v in r.asDict().items()}
                print(f"GOLD_ROW {name} {json.dumps(d)}", flush=True)
        print("ANALYTICS_GOLD_ALL_OK", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
