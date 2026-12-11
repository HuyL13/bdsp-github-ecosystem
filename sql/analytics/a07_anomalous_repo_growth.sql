-- A7: Repositories with anomalous activity spikes across the 30 sample days.
-- Definition: For non-bot activity, compare each repo's peak sample day against its average across all prior
-- active sample days (excluding tiny/one-off repos via: >= 5 prior active days, peak_events >= 200,
-- peak_actors >= 30). Ranks by spike_ratio = peak_events / prior_avg_events.
WITH daily AS (
    SELECT
        repo_id,
        max(repo_name) AS repo_name,
        CAST(created_at AS date) AS event_day,
        count(*) AS day_events,
        count(DISTINCT actor_id) AS day_actors,
        count_if(type = 'WatchEvent') AS day_stars,
        count_if(type = 'PushEvent') AS day_pushes
    FROM lake.curated.events
    WHERE created_at >= TIMESTAMP '{{START_DATE}} 00:00:00'
      AND created_at < TIMESTAMP '{{END_DATE}} 00:00:00'
      AND (actor_login IS NULL OR NOT ends_with(lower(actor_login), '[bot]'))
    GROUP BY repo_id, CAST(created_at AS date)
),
with_prior AS (
    SELECT
        repo_id,
        repo_name,
        event_day,
        day_events,
        day_actors,
        day_stars,
        day_pushes,
        count(*) OVER (PARTITION BY repo_id ORDER BY event_day ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_days,
        avg(CAST(day_events AS DOUBLE)) OVER (PARTITION BY repo_id ORDER BY event_day ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_avg_events
    FROM daily
),
spikes AS (
    SELECT
        repo_id,
        repo_name,
        event_day AS peak_day,
        day_events AS peak_events,
        day_actors AS peak_actors,
        day_stars AS peak_stars,
        day_pushes AS peak_pushes,
        prior_days,
        round(prior_avg_events, 1) AS prior_avg_events,
        round(day_events / prior_avg_events, 2) AS spike_ratio,
        row_number() OVER (PARTITION BY repo_id ORDER BY day_events / prior_avg_events DESC, day_events DESC) AS rn
    FROM with_prior
    WHERE prior_days >= 5
      AND prior_avg_events >= 10
      AND day_events >= 200
      AND day_actors >= 30
)
SELECT
    repo_id, repo_name, peak_day, peak_events, peak_actors, peak_stars, peak_pushes,
    prior_days, prior_avg_events, spike_ratio
FROM spikes
WHERE rn = 1
ORDER BY spike_ratio DESC, peak_events DESC
LIMIT 50;
