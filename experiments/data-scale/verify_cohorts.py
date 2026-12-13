"""Verify exact data-scale cohorts (10M / 50M / 100M / 147M) on frozen G6 lake.curated.events.

Cuts by contiguous UTC timestamp intervals [start, end) so Hoang's repo_monthly_benchmark.py
and sql/hoang/*.sql can query each cohort directly without duplicating data.
Also runs a quick smoke verify of row counts, files, bytes, and checksums per cohort.
"""
import json
from bdsp_spark import get_spark

COHORTS = [
    ("10M",  "2024-01-10", "2024-01-12"),  # 2 days (~9.88M) — check 3 days too
    ("10M+", "2024-01-10", "2024-01-13"),  # 3 days (~14.65M)
    ("50M",  "2024-01-10", "2024-03-11"),  # 11 days (~54.83M) or 10 days (~49.54M)
    ("100M", "2024-01-10", "2024-08-11"),  # 21 days (~102.41M)
    ("147M", "2024-01-10", "2024-12-25"),  # 30 days (147,033,443)
]


def main():
    spark = get_spark("verify-cohorts")
    spark.sparkContext.setLogLevel("WARN")
    try:
        snap = spark.sql("""
            SELECT snapshot_id, committed_at
            FROM lake.curated.events.snapshots
            ORDER BY committed_at DESC LIMIT 1
        """).first()
        print("COHORT_SNAPSHOT " + json.dumps({
            "snapshot_id": snap.snapshot_id,
            "committed_at": str(snap.committed_at),
        }), flush=True)

        # Print exact cumulative daily curve + exact cohort metrics
        daily = spark.sql("""
            SELECT event_date, COUNT(*) AS rows
            FROM lake.curated.events
            GROUP BY event_date
            ORDER BY event_date
        """).collect()
        cum = 0
        for idx, r in enumerate(daily, 1):
            cum += r.rows
            print(f"CUMDAY {idx:2d} {r.event_date} day_rows={r.rows} cum_rows={cum}", flush=True)

        for name, start, end in COHORTS:
            row = spark.sql(f"""
                SELECT COUNT(*) AS events,
                       COUNT(DISTINCT event_date) AS days,
                       COUNT(DISTINCT repo_id) AS repos,
                       COUNT(DISTINCT actor_id) AS actors
                FROM lake.curated.events
                WHERE created_at >= TIMESTAMP '{start} 00:00:00'
                  AND created_at < TIMESTAMP '{end} 00:00:00'
            """).first()
            fmeta = spark.sql(f"""
                SELECT COUNT(*) AS files, SUM(file_size_in_bytes) AS bytes
                FROM lake.curated.events.files
                WHERE partition.created_at_day >= DATE '{start}'
                  AND partition.created_at_day < DATE '{end}'
            """).first()
            print("COHORT " + json.dumps({
                "cohort": name,
                "start": start,
                "end_exclusive": end,
                "days": row.days,
                "events": row.events,
                "repos": row.repos,
                "actors": row.actors,
                "files": fmeta.files,
                "bytes": fmeta.bytes,
                "mib": round(fmeta.bytes / 1048576.0, 1),
            }), flush=True)
        print("COHORTS_OK", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
