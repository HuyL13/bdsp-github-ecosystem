"""Partitioning experiment: Layout A (days(created_at)) vs Layout B (days(created_at), type).

Modes:
  --mode build : create lake.exp.events_part_b from lake.curated.events (snapshot 5251356623844230468)
                 and dump Iceberg .files / .partitions metadata comparison.
  --mode bench : run 4 representative queries on --layout A|B and print structured PART_BENCH JSON lines.
"""
import argparse
import json
import time

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from bdsp_spark import get_spark

TABLE_A = "lake.curated.events"
TABLE_B = "lake.exp.events_part_b"


def table_metadata(spark, table):
    files = spark.sql(f"""
        SELECT COUNT(*) AS file_count,
               SUM(record_count) AS total_records,
               SUM(file_size_in_bytes) AS total_bytes,
               MIN(file_size_in_bytes) AS min_bytes,
               PERCENTILE_APPROX(file_size_in_bytes, 0.5) AS median_bytes,
               AVG(file_size_in_bytes) AS avg_bytes,
               MAX(file_size_in_bytes) AS max_bytes
        FROM {table}.files
    """).first().asDict()
    parts = spark.sql(f"SELECT COUNT(*) AS partition_count FROM {table}.partitions").first().partition_count
    files["partition_count"] = parts
    files["table"] = table
    return {k: (round(v, 1) if isinstance(v, float) else v) for k, v in files.items()}


def build_layout_b(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.exp")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE_B}")
    t0 = time.perf_counter()
    spark.sql(f"""
        CREATE TABLE {TABLE_B} (
            id BIGINT,
            type STRING,
            created_at TIMESTAMP,
            event_date DATE,
            actor_id BIGINT,
            actor_login STRING,
            repo_id BIGINT,
            repo_name STRING,
            org_id BIGINT,
            org_login STRING,
            public BOOLEAN,
            payload_json STRING
        ) USING iceberg
        PARTITIONED BY (days(created_at), type)
        TBLPROPERTIES ('write.parquet.compression-codec' = 'zstd')
    """)
    (spark.table(TABLE_A)
     .repartition(F.col("event_date"), F.col("type"))
     .sortWithinPartitions("created_at", "id")
     .writeTo(TABLE_B)
     .append())
    build_secs = round(time.perf_counter() - t0, 2)

    meta_a = table_metadata(spark, TABLE_A)
    meta_b = table_metadata(spark, TABLE_B)
    assert meta_a["total_records"] == meta_b["total_records"], (
        f"Row mismatch: A={meta_a['total_records']} vs B={meta_b['total_records']}"
    )

    # Breakdown of Layout B file sizes by event type (shows skew / small-file tradeoff)
    by_type = spark.sql(f"""
        SELECT partition.type AS event_type,
               COUNT(*) AS file_count,
               SUM(record_count) AS records,
               ROUND(AVG(file_size_in_bytes) / 1048576.0, 2) AS avg_mib,
               ROUND(SUM(file_size_in_bytes) / 1048576.0, 2) AS total_mib
        FROM {TABLE_B}.files
        GROUP BY partition.type
        ORDER BY total_mib DESC
    """).collect()
    type_stats = [r.asDict() for r in by_type]

    print("PART_BUILD " + json.dumps({
        "build_seconds": build_secs,
        "layout_a": meta_a,
        "layout_b": meta_b,
        "layout_b_by_type": type_stats,
    }, default=float), flush=True)


def dump_metadata(spark):
    meta_a = table_metadata(spark, TABLE_A)
    meta_b = table_metadata(spark, TABLE_B)
    assert meta_a["total_records"] == meta_b["total_records"], (
        f"Row mismatch: A={meta_a['total_records']} vs B={meta_b['total_records']}"
    )
    by_type = spark.sql(f"""
        SELECT partition.type AS event_type,
               COUNT(*) AS file_count,
               SUM(record_count) AS records,
               ROUND(AVG(file_size_in_bytes) / 1048576.0, 2) AS avg_mib,
               ROUND(SUM(file_size_in_bytes) / 1048576.0, 2) AS total_mib
        FROM {TABLE_B}.files
        GROUP BY partition.type
        ORDER BY total_mib DESC
    """).collect()
    print("PART_META " + json.dumps({
        "layout_a": meta_a,
        "layout_b": meta_b,
        "layout_b_by_type": [r.asDict() for r in by_type],
    }, default=float), flush=True)


def run_query(spark, table, qname):
    df = spark.table(table)
    t0 = time.perf_counter()
    if qname == "q1_full_daily_type":
        # Full 30-day scan: daily overview by type (Hoang Q01 on all 30 days)
        res = (df.groupBy("event_date", "type")
               .agg(F.count("*").alias("events"),
                    F.countDistinct("repo_id").alias("repos"),
                    F.countDistinct("actor_id").alias("actors")))
        s = res.agg(
            F.count("*").alias("rows"),
            F.sum(F.pmod(F.xxhash64("event_date", "type", "events", "repos", "actors"), F.lit(1000000007))).alias("checksum"),
        ).first()
    elif qname == "q2_week_push_concentration":
        # Date range (week 2024-01-10..16) + PushEvent filter (Hoang Q04)
        ap = (df.where((F.col("created_at") >= F.lit("2024-01-10 00:00:00").cast("timestamp"))
                       & (F.col("created_at") < F.lit("2024-01-17 00:00:00").cast("timestamp"))
                       & (F.col("type") == "PushEvent")
                       & F.col("actor_id").isNotNull()
                       & (F.col("actor_login").isNull() | ~F.lower("actor_login").endswith("[bot]")))
              .groupBy("repo_id").agg(F.count("*").alias("pushes"), F.countDistinct("actor_id").alias("actors"))
              .where((F.col("pushes") >= 20) & (F.col("actors") >= 3)))
        s = ap.agg(
            F.count("*").alias("rows"),
            F.sum(F.pmod(F.xxhash64("repo_id", "pushes", "actors"), F.lit(1000000007))).alias("checksum"),
        ).first()
    elif qname == "q3_30d_watch_top_repos":
        # Selective type filter across all 30 days (WatchEvent = 4.02% of rows -> huge partition pruning in Layout B)
        res = (df.where(F.col("type") == "WatchEvent")
               .groupBy("repo_id")
               .agg(F.count("*").alias("stars"), F.countDistinct("actor_id").alias("stargazers")))
        s = res.agg(
            F.count("*").alias("rows"),
            F.sum(F.pmod(F.xxhash64("repo_id", "stars", "stargazers"), F.lit(1000000007))).alias("checksum"),
        ).first()
    elif qname == "q4_30d_release_rare_type":
        # Very selective type filter across all 30 days (ReleaseEvent = 0.54% of rows)
        res = (df.where(F.col("type") == "ReleaseEvent")
               .groupBy("event_date", "repo_id")
               .agg(F.count("*").alias("releases")))
        s = res.agg(
            F.count("*").alias("rows"),
            F.sum(F.pmod(F.xxhash64("event_date", "repo_id", "releases"), F.lit(1000000007))).alias("checksum"),
        ).first()
    elif qname == "q5_week_gollum_date_and_type":
        # Both date-range + rare type filter (tests compound partition pruning)
        res = (df.where((F.col("created_at") >= F.lit("2024-01-10 00:00:00").cast("timestamp"))
                        & (F.col("created_at") < F.lit("2024-01-17 00:00:00").cast("timestamp"))
                        & (F.col("type") == "GollumEvent"))
               .groupBy("repo_id")
               .agg(F.count("*").alias("wiki_edits"), F.countDistinct("actor_id").alias("editors")))
        s = res.agg(
            F.count("*").alias("rows"),
            F.sum(F.pmod(F.xxhash64("repo_id", "wiki_edits", "editors"), F.lit(1000000007))).alias("checksum"),
        ).first()
    else:
        raise ValueError(f"Unknown query: {qname}")
    elapsed = round(time.perf_counter() - t0, 3)
    return {"query": qname, "seconds": elapsed, "result_rows": int(s["rows"]), "checksum": int(s["checksum"] or 0)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["build", "meta", "bench"], required=True)
    ap.add_argument("--layout", choices=["A", "B"], default="A")
    ap.add_argument("--run", type=int, default=1)
    args = ap.parse_args()

    spark = get_spark(f"partitioning-{args.mode}-{args.layout}")
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.mode == "build":
            build_layout_b(spark)
        elif args.mode == "meta":
            dump_metadata(spark)
        else:
            table = TABLE_A if args.layout == "A" else TABLE_B
            queries = [
                "q1_full_daily_type",
                "q2_week_push_concentration",
                "q3_30d_watch_top_repos",
                "q4_30d_release_rare_type",
                "q5_week_gollum_date_and_type",
            ]
            for q in queries:
                res = run_query(spark, table, q)
                res.update({"layout": args.layout, "table": table, "run": args.run})
                print("PART_BENCH " + json.dumps(res), flush=True)
        print("PART_DONE", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
