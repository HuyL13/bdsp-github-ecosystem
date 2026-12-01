"""Run parse_events.py on a laptop (no cluster) + self-check. Iceberg Hadoop catalog in data/lake/.

    JAVA_HOME=<jdk 11 or 17> .venv/bin/python spark-jobs/curate/local_run.py --date 2024-01-10 [--hours 2]

--hours N copies only the first N hour files of the day into a temp raw folder (fast test).
Checks: valid + rejected + duplicates == raw lines; a second run adds 0 rows (idempotent);
per-type tables sum to the matching events rows. Then exports a few Parquet samples for Hoàng
to data/samples/ (data/ is git-ignored).
"""
import argparse
import gzip
import os
import shutil
import sys
import tempfile
import types

from pyspark.sql import SparkSession

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
sys.path.insert(0, os.path.dirname(__file__))
os.environ["PYSPARK_PYTHON"] = sys.executable  # workers must use the same Python as the driver


def local_spark(app_name, catalog="lake"):
    cat = f"spark.sql.catalog.{catalog}"
    return (SparkSession.builder.master("local[*]").appName(app_name)
            .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.0")
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(cat, "org.apache.iceberg.spark.SparkCatalog")
            .config(f"{cat}.type", "hadoop")
            .config(f"{cat}.warehouse", f"file://{ROOT}/data/lake")
            .config("spark.driver.memory", "6g")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "16")
            .getOrCreate())


sys.modules["bdsp_spark"] = types.SimpleNamespace(get_spark=local_spark)
import parse_events  # noqa: E402  (needs the fake bdsp_spark above)

ap = argparse.ArgumentParser()
ap.add_argument("--date", required=True)
ap.add_argument("--hours", type=int)
a = ap.parse_args()

raw = f"{ROOT}/data/raw"
sub = a.date.replace("-", "/")
if a.hours:
    raw = tempfile.mkdtemp()
    os.makedirs(f"{raw}/{sub}")
    for h in range(a.hours):
        shutil.copy(f"{ROOT}/data/raw/{sub}/{a.date}-{h}.json.gz", f"{raw}/{sub}/")
    # dirty file: 1 duplicate of a real event, 1 truncated line, 1 event without type, 1 non-numeric id
    first = gzip.open(f"{raw}/{sub}/{a.date}-0.json.gz", "rb").readline()
    with gzip.open(f"{raw}/{sub}/{a.date}-dirty.json.gz", "wb") as f:
        f.write(first + first[:50] + b"\n" + b'{"id":"1","created_at":"2024-01-10T00:00:00Z"}\n'
                + b'{"id":"x1","type":"WatchEvent","created_at":"2024-01-10T00:00:00Z"}\n')
shutil.rmtree(f"{ROOT}/data/lake", ignore_errors=True)

args = ["--date", a.date, "--raw", f"file://{raw}"]
m1 = parse_events.main(args)[0]
m2 = parse_events.main(args)[0]

lines = sum(sum(1 for _ in gzip.open(os.path.join(f"{raw}/{sub}", f), "rb")) for f in os.listdir(f"{raw}/{sub}") if f.endswith(".json.gz"))
assert m1["raw_lines"] == lines, (m1["raw_lines"], lines)
assert m1["valid_unique"] + sum(m1["rejected"].values()) + m1["duplicates_in_batch"] == lines
assert m1["added"]["events"] == m1["valid_unique"], m1
assert all(v == 0 for v in m2["added"].values()), m2  # rerun inserts nothing
if a.hours:
    assert m1["duplicates_in_batch"] == 1 and m1["rejected"] == {
        "unparseable_or_no_id": 1, "no_type": 1, "non_numeric_id": 1}, m1

spark = local_spark("check")
by_type = {r.type: r["count"] for r in spark.table("lake.curated.events").groupBy("type").count().collect()}
for table, (etype, _) in parse_events.tables().items():
    assert spark.table(f"lake.curated.{table}").count() == by_type.get(etype, 0), table

out = f"{ROOT}/data/samples/{a.date}"
for t in ["events", "push_events", "pull_request_events", "issues_events", "fork_events"]:
    spark.table(f"lake.curated.{t}").coalesce(1).write.mode("overwrite").parquet(f"{out}/{t}")
print("LOCAL_RUN_OK", m1, f"samples: {out}")

import data_quality  # noqa: E402
with open(f"{ROOT}/data/samples/{a.date}/data-quality.md", "w") as f:
    f.write(data_quality.report(spark))
print("DATA_QUALITY_OK")
