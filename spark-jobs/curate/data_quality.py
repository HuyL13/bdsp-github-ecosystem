"""Data-quality report of lake.curated.* as Markdown (stdout). Paste the output into docs/data-quality.md.

    bash infra/scripts/submit-job.sh spark-jobs/curate/data_quality.py
"""
import argparse
import json

from pyspark.sql import functions as F

from bdsp_spark import get_spark


def md_table(header, rows):
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def report(spark, ns="lake.curated"):
    out = []
    runs = [json.loads(r.metrics) for r in spark.table(f"{ns}.ingest_runs").orderBy("batch_date").collect()]
    out.append("## Ingestion (per raw day)\n")
    out.append(md_table(["date", "raw lines", "rejected", "duplicates (same id)", "valid unique"],
                        [(m["date"], f'{m["raw_lines"]:,}', json.dumps(m["rejected"]) if m["rejected"] else 0,
                          m["duplicates_in_batch"], f'{m["valid_unique"]:,}') for m in runs]))

    ev = spark.table(f"{ns}.events")
    total = ev.count()
    out.append("\n## Events by type\n")
    out.append(md_table(["type", "events", "%"], [(r.type, f"{r['count']:,}", f"{100 * r['count'] / total:.2f}")
                        for r in ev.groupBy("type").count().orderBy(F.desc("count")).collect()]))

    out.append("\n## Events by hour (UTC)\n")
    out.append(md_table(["date", "hour", "events"], [(r.event_date, r.h, f"{r['count']:,}") for r in
                        ev.groupBy("event_date", F.hour("created_at").alias("h")).count().orderBy("event_date", "h").collect()]))

    out.append("\n## NULL rate per column (%) — only columns with NULLs\n")
    rows = []
    for t in [r.tableName for r in spark.sql(f"SHOW TABLES IN {ns}").collect()]:
        if t in ("ingest_runs", "rejected_lines"):
            continue
        df = spark.table(f"{ns}.{t}")
        agg = df.agg(F.count(F.lit(1)).alias("_n"),
                     *[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).first().asDict()
        n = agg.pop("_n")
        nulls = ", ".join(f"{c} {100 * v / n:.1f}" for c, v in agg.items() if v) or "—"
        rows.append((t, f"{n:,}", nulls))
    out.append(md_table(["table", "rows", "NULL %"], rows))

    rej = spark.table(f"{ns}.rejected_lines")
    out.append("\n## Rejected lines (sample)\n")
    out.append(md_table(["batch_date", "reason", "value (first 120 chars)"],
                        [(r.batch_date, r.reject_reason, r.value[:120].replace("|", "\\|")) for r in rej.limit(10).collect()]))
    return "\n".join(out)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--namespace", default="lake.curated")
    a = ap.parse_args()
    spark = get_spark("data-quality")
    spark.sparkContext.setLogLevel("WARN")
    print(report(spark, a.namespace))
    print("DATA_QUALITY_OK")
