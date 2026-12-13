"""Gate G2 smoke test: proves the whole storage path works on the cluster.

1. Write a small gzip JSON file to s3a://raw/_smoke/  (same shape as a GH Archive line)
2. Read it back with spark.read.json                  (S3A path that Hiếu's parser will use)
3. Write it into Iceberg table lake.smoke.events      (JDBC catalog + S3FileIO)
4. Append again, read the table, list snapshots       (Iceberg commits / time travel work)
Exits non-zero if any count is wrong.
"""
import sys

from pyspark.sql import functions as F

from bdsp_spark import get_spark

spark = get_spark("g2-smoke-iceberg")
spark.sparkContext.setLogLevel("WARN")

N = 10_000
sample = (
    spark.range(N)
    .select(
        F.col("id").cast("string").alias("id"),
        F.element_at(F.array(*[F.lit(t) for t in ["PushEvent", "WatchEvent", "IssuesEvent", "PullRequestEvent"]]),
                     (F.col("id") % 4 + 1).cast("int")).alias("type"),
        F.struct((F.col("id") % 500).alias("id"), F.concat(F.lit("user"), F.col("id") % 500).alias("login")).alias("actor"),
        F.struct((F.col("id") % 50).alias("id"), F.concat(F.lit("org/repo"), F.col("id") % 50).alias("name")).alias("repo"),
        F.date_format(F.timestamp_seconds(F.lit(1704067200) + F.col("id") * 60), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("created_at"),
    )
)

raw_path = "s3a://raw/_smoke/sample.json.gz"
sample.coalesce(1).write.mode("overwrite").option("compression", "gzip").json(raw_path)
print(f"[1] wrote {N} JSON lines to {raw_path}")

raw = spark.read.json(raw_path)
raw_count = raw.count()
print(f"[2] read back {raw_count} rows via S3A; schema:")
raw.printSchema()

events = raw.select(
    F.col("id"),
    F.col("type"),
    F.to_timestamp("created_at").alias("created_at"),
    F.col("actor.id").alias("actor_id"),
    F.col("actor.login").alias("actor_login"),
    F.col("repo.id").alias("repo_id"),
    F.col("repo.name").alias("repo_name"),
)

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.smoke")
spark.sql("DROP TABLE IF EXISTS lake.smoke.events PURGE")
events.writeTo("lake.smoke.events").using("iceberg").partitionedBy(F.days("created_at")).create()
events.writeTo("lake.smoke.events").append()
print("[3] created lake.smoke.events and appended a second batch")

table_count = spark.table("lake.smoke.events").count()
print(f"[4] lake.smoke.events rows = {table_count}")
spark.sql("SELECT type, count(*) AS n FROM lake.smoke.events GROUP BY type ORDER BY type").show()
spark.sql("SELECT snapshot_id, operation, summary['added-records'] AS added FROM lake.smoke.events.snapshots").show(truncate=False)
spark.sql("SELECT partition, record_count, file_count FROM lake.smoke.events.partitions ORDER BY partition").show(truncate=False)

ok = raw_count == N and table_count == 2 * N
print("G2 SMOKE TEST:", "PASS" if ok else "FAIL")
spark.stop()
sys.exit(0 if ok else 1)
