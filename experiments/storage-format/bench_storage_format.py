"""Storage format experiment: Raw JSON.gz vs Parquet (zstd) vs Iceberg (Parquet zstd).

Evaluated on the exact same contiguous 7-day G3 dataset (2024-01-10..2024-01-16, 33,659,115 curated events):
  - Raw JSON.gz: s3a://raw/gharchive/2024/01/{10..16}/*.json.gz (168 files, ~14 GiB)
  - Parquet:     s3a://warehouse/exp_storage_format/parquet_events_week1 (partitioned by event_date, zstd)
  - Iceberg:     lake.curated.events filtered to 2024-01-10..2024-01-16

Modes:
  --mode build : materialize the Parquet table from lake.curated.events (week 2024-01-10..16)
                 AND time a clean raw JSON.gz -> Parquet ETL pass on 1 day (2024-01-10) for ETL comparison.
  --mode bench : run 4 representative queries on --format json_gz|parquet|iceberg and emit FORMAT_BENCH JSON.
"""
import argparse
import json
import time

from pyspark.sql import functions as F
from pyspark.sql import types as T

from bdsp_spark import get_spark

PARQUET_PATH = "s3a://warehouse/exp_storage_format/parquet_events_week1"
PARQUET_ETL_1D = "s3a://warehouse/exp_storage_format/parquet_etl_1d_tmp"
RAW_WEEK_PATHS = [f"s3a://raw/gharchive/2024/01/{d:02d}/*.json.gz" for d in range(10, 17)]
RAW_1D_PATH = "s3a://raw/gharchive/2024/01/10/*.json.gz"

RAW_SCHEMA = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("type", T.StringType()),
    T.StructField("created_at", T.StringType()),
    T.StructField("public", T.BooleanType()),
    T.StructField("actor", T.StructType([
        T.StructField("id", T.LongType()),
        T.StructField("login", T.StringType()),
    ])),
    T.StructField("repo", T.StructType([
        T.StructField("id", T.LongType()),
        T.StructField("name", T.StringType()),
    ])),
    T.StructField("org", T.StructType([
        T.StructField("id", T.LongType()),
        T.StructField("login", T.StringType()),
    ])),
])


def read_raw_df(spark, paths):
    raw = spark.read.schema(RAW_SCHEMA).json(paths)
    ts = F.to_timestamp("created_at")
    return raw.select(
        F.col("id").cast("bigint").alias("id"),
        F.col("type").alias("type"),
        ts.alias("created_at"),
        F.to_date(ts).alias("event_date"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.col("org.id").alias("org_id"),
        F.col("org.login").alias("org_login"),
        F.col("public").alias("public"),
    )


def build_parquet(spark):
    # 1. Materialize 7-day Parquet dataset with identical rows/schema to Iceberg events (for fair query benchmark)
    t0 = time.perf_counter()
    ice_week = (spark.table("lake.curated.events")
                .where((F.col("created_at") >= F.lit("2024-01-10 00:00:00").cast("timestamp"))
                       & (F.col("created_at") < F.lit("2024-01-17 00:00:00").cast("timestamp")))
                .drop("payload_json"))
    (ice_week.repartition(F.col("event_date"))
     .sortWithinPartitions("created_at", "id")
     .write.mode("overwrite")
     .option("compression", "zstd")
     .partitionBy("event_date")
     .parquet(PARQUET_PATH))
    mat_secs = round(time.perf_counter() - t0, 2)
    pq_rows = spark.read.parquet(PARQUET_PATH).count()

    # 2. Measure clean raw JSON.gz -> Parquet (events table only) write time for 1 day (2024-01-10)
    t1 = time.perf_counter()
    df_1d = read_raw_df(spark, [RAW_1D_PATH]).dropDuplicates(["id"])
    (df_1d.repartition(1)
     .sortWithinPartitions("created_at", "id")
     .write.mode("overwrite")
     .option("compression", "zstd")
     .parquet(PARQUET_ETL_1D))
    etl_1d_secs = round(time.perf_counter() - t1, 2)
    etl_1d_rows = spark.read.parquet(PARQUET_ETL_1D).count()

    # 3. Also measure Iceberg week1 exact file size from metadata
    ice_meta = spark.sql("""
        SELECT COUNT(*) AS files, SUM(record_count) AS rows, SUM(file_size_in_bytes) AS bytes
        FROM lake.curated.events.files
        WHERE partition.created_at_day BETWEEN DATE'2024-01-10' AND DATE'2024-01-16'
    """).first().asDict()

    print("FORMAT_BUILD " + json.dumps({
        "parquet_week1_rows": pq_rows,
        "parquet_materialize_seconds": mat_secs,
        "parquet_etl_1d_seconds": etl_1d_secs,
        "parquet_etl_1d_rows": etl_1d_rows,
        "iceberg_week1": ice_meta,
    }), flush=True)


def load_format(spark, fmt, single_day=False):
    if fmt == "json_gz":
        # Raw JSON.gz has directory layout YYYY/MM/DD/*.json.gz (manual path pruning only if user selects paths;
        # full-week queries scan all 168 files, single-day query tests full-week scan without partition metadata
        # vs path-pruned scan — we run on RAW_WEEK_PATHS to show real format behavior without catalog pruning).
        return read_raw_df(spark, RAW_WEEK_PATHS)
    elif fmt == "parquet":
        return spark.read.parquet(PARQUET_PATH)
    elif fmt == "iceberg":
        return (spark.table("lake.curated.events")
                .where((F.col("created_at") >= F.lit("2024-01-10 00:00:00").cast("timestamp"))
                       & (F.col("created_at") < F.lit("2024-01-17 00:00:00").cast("timestamp"))))
    raise ValueError(fmt)


def run_query(spark, fmt, qname):
    df = load_format(spark, fmt)
    t0 = time.perf_counter()
    if qname == "q1_daily_overview":
        # Hoang Q01: events, distinct repos, distinct actors by day & type
        res = (df.groupBy("event_date", "type")
               .agg(F.count("*").alias("events"),
                    F.countDistinct("repo_id").alias("repos"),
                    F.countDistinct("actor_id").alias("actors")))
        s = res.agg(
            F.count("*").alias("rows"),
            F.sum("events").alias("total_events"),
            F.sum(F.pmod(F.xxhash64("event_date", "type", "events", "repos", "actors"), F.lit(1000000007))).alias("checksum"),
        ).first()
    elif qname == "q2_repo_actors_top50":
        # Hoang Q02: top 50 repos by distinct non-bot actors
        res = (df.where(F.col("actor_login").isNull() | ~F.lower("actor_login").endswith("[bot]"))
               .groupBy("repo_id")
               .agg(F.count("*").alias("events"), F.countDistinct("actor_id").alias("active_actors"))
               .orderBy(F.desc("active_actors"), F.desc("events"), F.asc("repo_id"))
               .limit(50))
        s = res.agg(
            F.count("*").alias("rows"),
            F.sum("events").alias("total_events"),
            F.sum(F.pmod(F.xxhash64("repo_id", "events", "active_actors"), F.lit(1000000007))).alias("checksum"),
        ).first()
    elif qname == "q3_push_concentration":
        # Hoang Q04: PushEvent concentration (non-bot, >=3 actors, >=20 pushes)
        res = (df.where((F.col("type") == "PushEvent")
                        & F.col("actor_id").isNotNull()
                        & (F.col("actor_login").isNull() | ~F.lower("actor_login").endswith("[bot]")))
               .groupBy("repo_id")
               .agg(F.count("*").alias("pushes"), F.countDistinct("actor_id").alias("actors"))
               .where((F.col("pushes") >= 20) & (F.col("actors") >= 3)))
        s = res.agg(
            F.count("*").alias("rows"),
            F.sum("pushes").alias("total_events"),
            F.sum(F.pmod(F.xxhash64("repo_id", "pushes", "actors"), F.lit(1000000007))).alias("checksum"),
        ).first()
    elif qname == "q4_single_day_watch":
        # Selective 1-day + WatchEvent filter (tests partition pruning + column pruning + predicate pushdown)
        if fmt == "parquet":
            sub = df.where((F.col("event_date") == F.lit("2024-01-15").cast("date")) & (F.col("type") == "WatchEvent"))
        else:
            sub = df.where((F.col("created_at") >= F.lit("2024-01-15 00:00:00").cast("timestamp"))
                           & (F.col("created_at") < F.lit("2024-01-16 00:00:00").cast("timestamp"))
                           & (F.col("type") == "WatchEvent"))
        res = sub.groupBy("repo_id").agg(F.count("*").alias("stars"))
        s = res.agg(
            F.count("*").alias("rows"),
            F.sum("stars").alias("total_events"),
            F.sum(F.pmod(F.xxhash64("repo_id", "stars"), F.lit(1000000007))).alias("checksum"),
        ).first()
    else:
        raise ValueError(qname)
    elapsed = round(time.perf_counter() - t0, 3)
    return {
        "format": fmt,
        "query": qname,
        "seconds": elapsed,
        "result_rows": int(s["rows"]),
        "matched_events": int(s["total_events"] or 0),
        "checksum": int(s["checksum"] or 0),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["build", "bench"], required=True)
    ap.add_argument("--format", choices=["json_gz", "parquet", "iceberg"], default="iceberg")
    ap.add_argument("--run", type=int, default=1)
    args = ap.parse_args()

    spark = get_spark(f"storage-format-{args.mode}-{args.format}")
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.mode == "build":
            build_parquet(spark)
        else:
            for q in ["q1_daily_overview", "q2_repo_actors_top50", "q3_push_concentration", "q4_single_day_watch"]:
                res = run_query(spark, args.format, q)
                res["run"] = args.run
                print("FORMAT_BENCH " + json.dumps(res), flush=True)
        print("FORMAT_DONE", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
