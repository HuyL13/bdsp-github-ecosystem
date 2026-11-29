"""Template for a project job. Copy this file to start a new one.

Run on the cluster (no image rebuild needed):
    bash infra/scripts/submit-job.sh spark-jobs/examples/hello_lake.py -- --limit 5
"""
import argparse

from bdsp_spark import get_spark

parser = argparse.ArgumentParser()
parser.add_argument("--limit", type=int, default=10)
args = parser.parse_args()

spark = get_spark("hello-lake")
spark.sparkContext.setLogLevel("WARN")

print("Namespaces in catalog `lake`:")
spark.sql("SHOW NAMESPACES IN lake").show()

print("Files under s3a://raw/ (top level):")
jvm = spark.sparkContext._jvm
conf = spark.sparkContext._jsc.hadoopConfiguration()
path = jvm.org.apache.hadoop.fs.Path("s3a://raw/")
for st in path.getFileSystem(conf).listStatus(path):
    print("  ", st.getPath().toString())

if spark.catalog.tableExists("lake.smoke.events"):
    print(f"First {args.limit} rows of lake.smoke.events:")
    spark.table("lake.smoke.events").orderBy("created_at").show(args.limit, truncate=False)

print("HELLO_LAKE_OK")
spark.stop()
