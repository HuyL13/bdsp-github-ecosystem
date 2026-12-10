"""G7 candidate: exact unique event actors per repository/month.

Compatible with experiments/{scale-out,fault-tolerance}/run.sh via JOB=...
Includes bots by default to use the whole input; --exclude-bots is optional.
"""
import argparse
import json
import time
from datetime import date

from pyspark.sql import functions as F

from bdsp_spark import get_spark


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", default="lake.curated.events")
    parser.add_argument("--iterations", type=int, default=1)
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat, help="Exclusive UTC end date")
    parser.add_argument("--exclude-bots", action="store_true")
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("--iterations must be positive")
    if args.start and args.end and args.start >= args.end:
        parser.error("--end must be after --start")

    spark = get_spark("repo-monthly-benchmark")
    spark.sparkContext.setLogLevel("WARN")
    try:
        events = spark.table(args.table)
        if args.start:
            events = events.where(F.col("created_at") >= F.lit(str(args.start)).cast("timestamp"))
        if args.end:
            events = events.where(F.col("created_at") < F.lit(str(args.end)).cast("timestamp"))
        if args.exclude_bots:
            events = events.where(F.col("actor_login").isNull() | ~F.lower("actor_login").endswith("[bot]"))
        input_rows = events.count()
        if input_rows == 0:
            raise RuntimeError("Empty benchmark input: check table and date bounds")
        for iteration in range(args.iterations):
            started = time.perf_counter()
            result = (events.groupBy("repo_id", F.date_trunc("month", "created_at").alias("month"))
                      .agg(F.count("*").alias("events"),
                           F.countDistinct("actor_id").alias("active_actors")))
            summary = result.agg(
                F.count("*").alias("result_rows"),
                F.sum(F.pmod(F.xxhash64("repo_id", "month", "events", "active_actors"),
                             F.lit(1000000007))).alias("checksum"),
            ).first()
            elapsed = time.perf_counter() - started
            print("BENCH " + json.dumps({
                "iteration": iteration,
                "seconds": round(elapsed, 6),
                "input_rows": input_rows,
                "rows_per_sec": round(input_rows / elapsed),
                "result_rows": summary["result_rows"],
                "checksum": summary["checksum"],
            }), flush=True)
        print("BENCH_DONE", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
