"""Capture Spark execution plan (explain formatted) + live Spark UI REST API stage/shuffle/skew metrics
for:
  1. G7 benchmark (repo_monthly_benchmark query on 30 days, 147M events)
  2. Partitioning Layout A vs Layout B (type = 'ReleaseEvent' and type = 'WatchEvent')
"""
import json
import time
import urllib.request

from pyspark.sql import functions as F

from bdsp_spark import get_spark


def fetch_ui_json(path):
    url = f"http://127.0.0.1:4040/api/v1{path}"
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read().decode())


def dump_stages_summary(app_id, label):
    stages = fetch_ui_json(f"/applications/{app_id}/stages?status=complete")
    out = []
    for st in sorted(stages, key=lambda x: x["stageId"]):
        sid = st["stageId"]
        detail = fetch_ui_json(f"/applications/{app_id}/stages/{sid}/{st['attemptId']}")
        if isinstance(detail, list):
            detail = detail[0] if detail else {}
        tasks = list(detail.get("tasks", {}).values()) if isinstance(detail, dict) else []
        durs = sorted(t.get("duration", 0) for t in tasks if t.get("status") == "SUCCESS")
        med = durs[len(durs) // 2] if durs else 0
        mx = durs[-1] if durs else 0
        out.append({
            "stageId": sid,
            "name": st.get("name", "")[:80],
            "numTasks": st.get("numCompleteTasks", 0),
            "inputBytes": st.get("inputBytes", 0),
            "inputRecords": st.get("inputRecords", 0),
            "shuffleReadBytes": st.get("shuffleReadBytes", 0),
            "shuffleReadRecords": st.get("shuffleReadRecords", 0),
            "shuffleWriteBytes": st.get("shuffleWriteBytes", 0),
            "shuffleWriteRecords": st.get("shuffleWriteRecords", 0),
            "executorRunTimeMs": st.get("executorRunTime", 0),
            "taskDurationMs_min": durs[0] if durs else 0,
            "taskDurationMs_median": med,
            "taskDurationMs_max": mx,
            "skew_max_over_median": round(mx / med, 2) if med > 0 else 0,
        })
    print(f"UI_STAGES_{label} " + json.dumps(out), flush=True)


def main():
    spark = get_spark("execution-plan-capture")
    spark.sparkContext.setLogLevel("WARN")
    app_id = spark.sparkContext.applicationId
    try:
        # 1. G7 benchmark formatted plan + execution
        events = spark.table("lake.curated.events")
        g7 = (events.groupBy("repo_id", F.date_trunc("month", "created_at").alias("month"))
              .agg(F.count("*").alias("events"),
                   F.countDistinct("actor_id").alias("active_actors")))
        summary_df = g7.agg(
            F.count("*").alias("result_rows"),
            F.sum(F.pmod(F.xxhash64("repo_id", "month", "events", "active_actors"), F.lit(1000000007))).alias("checksum"),
        )
        print("=== G7_EXPLAIN_FORMATTED_START ===", flush=True)
        summary_df.explain("formatted")
        print("=== G7_EXPLAIN_FORMATTED_END ===", flush=True)

        t0 = time.perf_counter()
        row = summary_df.first()
        g7_secs = round(time.perf_counter() - t0, 3)
        print("G7_RUN " + json.dumps({
            "seconds": g7_secs,
            "result_rows": int(row["result_rows"]),
            "checksum": int(row["checksum"]),
        }), flush=True)
        dump_stages_summary(app_id, "G7")

        # 2. Layout A vs Layout B formatted plans for type = 'ReleaseEvent'
        for label, table in [("LAYOUT_A", "lake.curated.events"), ("LAYOUT_B", "lake.exp.events_part_b")]:
            q = (spark.table(table)
                 .where(F.col("type") == "ReleaseEvent")
                 .groupBy("event_date", "repo_id")
                 .agg(F.count("*").alias("releases")))
            print(f"=== {label}_RELEASE_EXPLAIN_START ===", flush=True)
            q.explain("formatted")
            print(f"=== {label}_RELEASE_EXPLAIN_END ===", flush=True)
            t1 = time.perf_counter()
            cnt = q.count()
            print(f"PART_PLAN_{label} " + json.dumps({"seconds": round(time.perf_counter() - t1, 3), "rows": cnt}), flush=True)

        dump_stages_summary(app_id, "ALL")
        print("EXECUTION_PLAN_OK", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
