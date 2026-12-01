"""PLACEHOLDER benchmark (replace with Hoàng's query at gate G7): a shuffle-heavy aggregation on lake.curated.events.

Prints one `BENCH {json}` line per iteration: seconds, input rows, result rows and an order-independent checksum
of the result (used to prove that a run with a killed executor returns the same answer).
"""
import argparse
import json
import time

from pyspark.sql import functions as F

from bdsp_spark import get_spark

p = argparse.ArgumentParser()
p.add_argument("--table", default="lake.curated.events")
p.add_argument("--iterations", type=int, default=1)
a = p.parse_args()

spark = get_spark("benchmark")
spark.sparkContext.setLogLevel("WARN")
events = spark.table(a.table)
input_rows = events.count()

for i in range(a.iterations):
    t0 = time.time()
    result = (events.groupBy("repo_id", F.hour("created_at").alias("hour"), "type")
              .agg(F.count("*").alias("events"), F.countDistinct("actor_id").alias("contributors")))
    row = result.agg(F.count("*").alias("rows"),
                     F.sum(F.pmod(F.xxhash64("repo_id", "hour", "type", "events", "contributors"),
                                  F.lit(1000000007))).alias("checksum")).first()
    secs = time.time() - t0
    print("BENCH " + json.dumps({"iteration": i, "seconds": round(secs, 2), "input_rows": input_rows,
                                 "rows_per_sec": round(input_rows / secs), "result_rows": row["rows"],
                                 "checksum": row["checksum"]}), flush=True)
print("BENCH_DONE")
spark.stop()
