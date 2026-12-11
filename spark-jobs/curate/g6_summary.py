"""G6 summary & integrity verification across all curated Iceberg tables.

Checks:
  - Total curated days and event count in lake.curated.events
  - Zero negative counts (commit_count < 0 in push_events, asset_count < 0 in release_events)
  - Per-table row count, Iceberg data file count, total bytes, and latest snapshot ID
  - Latest 5 snapshots of lake.curated.events

Run on cluster:
  bash infra/scripts/submit-job.sh spark-jobs/curate/g6_summary.py --driver-node storage --executors 3
"""
import argparse

from bdsp_spark import get_spark


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--namespace", default="lake.curated")
    ap.add_argument("--expected-days", type=int, default=30)
    args = ap.parse_args()
    ns = args.namespace

    spark = get_spark("g6-summary")
    spark.sparkContext.setLogLevel("WARN")
    try:
        neg_commit = spark.sql(f"SELECT COUNT(*) AS n FROM {ns}.push_events WHERE commit_count < 0").first().n
        neg_asset = spark.sql(f"SELECT COUNT(*) AS n FROM {ns}.release_events WHERE asset_count < 0").first().n
        total_events = spark.sql(f"SELECT COUNT(*) AS n FROM {ns}.events").first().n
        days_count = spark.sql(f"SELECT COUNT(DISTINCT event_date) AS n FROM {ns}.events").first().n
        print(f"G6_CHECK days={days_count} total_events={total_events} commit_count<0={neg_commit} asset_count<0={neg_asset}", flush=True)

        print("=== TABLE STATS (files & size) ===", flush=True)
        for r in spark.sql(f"SHOW TABLES IN {ns}").collect():
            t = r.tableName
            if t in ("ingest_runs", "rejected_lines"):
                continue
            cnt = spark.sql(f"SELECT COUNT(*) AS n FROM {ns}.{t}").first().n
            fs = spark.sql(f"SELECT COUNT(*) AS files, COALESCE(SUM(file_size_in_bytes), 0) AS bytes FROM {ns}.{t}.files").first()
            snap = spark.sql(f"SELECT snapshot_id, committed_at FROM {ns}.{t}.snapshots ORDER BY committed_at DESC LIMIT 1").first()
            print(
                f"TABLE {t}: rows={cnt} files={fs.files} bytes={fs.bytes} "
                f"({fs.bytes / 1024 / 1024:.1f} MiB) snapshot_id={snap.snapshot_id} committed_at={snap.committed_at}",
                flush=True,
            )

        print("=== EVENTS LATEST SNAPSHOTS ===", flush=True)
        for r in spark.sql(
            f"SELECT snapshot_id, committed_at, operation, summary['total-records'] AS total_records, "
            f"summary['total-data-files'] AS total_files, summary['total-files-size'] AS total_bytes "
            f"FROM {ns}.events.snapshots ORDER BY committed_at DESC LIMIT 5"
        ).collect():
            print(
                f"SNAP {r.snapshot_id} at={r.committed_at} op={r.operation} "
                f"records={r.total_records} files={r.total_files} bytes={r.total_bytes}",
                flush=True,
            )

        assert days_count == args.expected_days, f"Expected {args.expected_days} days, got {days_count}"
        assert neg_commit == 0 and neg_asset == 0, f"Negative values found: commit={neg_commit}, asset={neg_asset}"
        print("G6_SUMMARY_OK", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
