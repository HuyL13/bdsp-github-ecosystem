"""Raw GH Archive (.json.gz) -> Iceberg tables lake.curated.*  (schema v1: docs/schema/event-schema.md)

    bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --date 2024-01-10
    bash infra/scripts/submit-job.sh spark-jobs/curate/parse_events.py -- --start 2024-01-10 --end 2024-01-16

One raw day folder is the unit of work. Re-running a day is safe: rows are inserted with
MERGE ... WHEN NOT MATCHED (dedup on `id`), rejects of that day are replaced.

- Lines are parsed with an explicit schema (from_json): no schema inference over 17 GB/day,
  fields missing in some periods (e.g. PushEvent.size after 10/2025) simply become NULL.
- Lines that are not JSON or lack id/type/created_at go to lake.curated.rejected_lines;
  per-day counts (raw lines, rejects, duplicates, rows added) go to lake.curated.ingest_runs.
- Types without their own table (MemberEvent, GollumEvent, ...) keep their payload in events.payload_json.
"""
import argparse
import json
from datetime import date, timedelta

from pyspark import StorageLevel
from pyspark.sql import functions as F

from bdsp_spark import get_spark

USER = "STRUCT<id: BIGINT, login: STRING>"
LABELS = "ARRAY<STRUCT<name: STRING>>"
PAYLOAD = f"""STRUCT<
  action: STRING, number: INT,
  push_id: BIGINT, size: INT, distinct_size: INT, head: STRING, before: STRING,
  commits: ARRAY<STRUCT<sha: STRING>>,
  ref: STRING, ref_type: STRING, master_branch: STRING, description: STRING, pusher_type: STRING,
  pull_request: STRUCT<id: BIGINT, number: INT, state: STRING, title: STRING, user: {USER},
    author_association: STRING, created_at: TIMESTAMP, closed_at: TIMESTAMP, merged_at: TIMESTAMP,
    merged: BOOLEAN, draft: BOOLEAN, commits: INT, additions: INT, deletions: INT, changed_files: INT,
    comments: INT, review_comments: INT, labels: {LABELS},
    head: STRUCT<ref: STRING, repo: STRUCT<id: BIGINT>>, base: STRUCT<ref: STRING, repo: STRUCT<id: BIGINT>>>,
  issue: STRUCT<id: BIGINT, number: INT, title: STRING, state: STRING, state_reason: STRING, user: {USER},
    author_association: STRING, comments: INT, created_at: TIMESTAMP, closed_at: TIMESTAMP, labels: {LABELS},
    pull_request: STRUCT<url: STRING>>,
  comment: STRUCT<id: BIGINT, user: {USER}, author_association: STRING, created_at: TIMESTAMP, body: STRING,
    path: STRING, commit_id: STRING, pull_request_review_id: BIGINT, in_reply_to_id: BIGINT>,
  review: STRUCT<id: BIGINT, state: STRING, user: {USER}, author_association: STRING, submitted_at: TIMESTAMP>,
  forkee: STRUCT<id: BIGINT, full_name: STRING, owner: {USER}, created_at: TIMESTAMP>,
  release: STRUCT<id: BIGINT, tag_name: STRING, name: STRING, draft: BOOLEAN, prerelease: BOOLEAN,
    created_at: TIMESTAMP, published_at: TIMESTAMP, author: {USER}, assets: ARRAY<STRUCT<id: BIGINT>>>
>"""
EVENT = f"""id STRING, type STRING, created_at TIMESTAMP, public BOOLEAN,
  actor STRUCT<id: BIGINT, login: STRING, display_login: STRING>, repo STRUCT<id: BIGINT, name: STRING>,
  org {USER}, payload {PAYLOAD}"""


def tables():
    """table -> (event type, {column: expr}). Every table also gets the COMMON columns.
    A function because Column expressions need an active SparkSession."""
    p = F.col("payload")
    pr, iss, cm, rv = p.pull_request, p.issue, p.comment, p.review

    names = lambda labels: F.transform(labels, lambda x: x["name"])  # noqa: E731
    # F.size(NULL) is -1 with ANSI mode off, so guard it: missing array -> NULL
    length = lambda arr: F.when(arr.isNotNull(), F.size(arr))  # noqa: E731
    return {
        "push_events": ("PushEvent", {
            "push_id": p.push_id, "ref": p.ref, "head": p.head, "before": p.before,
            # `size` disappeared from the API in 10/2025; fall back to the commits array
            "commit_count": F.coalesce(p.size, length(p.commits)), "distinct_commit_count": p.distinct_size}),
        "pull_request_events": ("PullRequestEvent", {
            "action": p.action, "number": p.number, "pr_id": pr.id, "state": pr.state, "title": pr.title,
            "author_id": pr.user.id, "author_login": pr.user.login, "author_association": pr.author_association,
            "pr_created_at": pr.created_at, "pr_closed_at": pr.closed_at, "pr_merged_at": pr.merged_at,
            "merged": pr.merged, "draft": pr.draft, "commits": pr.commits, "additions": pr.additions,
            "deletions": pr.deletions, "changed_files": pr.changed_files, "comments": pr.comments,
            "review_comments": pr.review_comments, "labels": names(pr.labels),
            "head_ref": pr.head.ref, "head_repo_id": pr.head.repo.id, "base_ref": pr.base.ref}),
        "issues_events": ("IssuesEvent", {
            "action": p.action, "number": iss.number, "issue_id": iss.id, "title": iss.title, "state": iss.state,
            "state_reason": iss.state_reason, "author_id": iss.user.id, "author_login": iss.user.login,
            "author_association": iss.author_association, "comments": iss.comments,
            "issue_created_at": iss.created_at, "issue_closed_at": iss.closed_at, "labels": names(iss.labels)}),
        "issue_comment_events": ("IssueCommentEvent", {
            "action": p.action, "issue_number": iss.number, "issue_id": iss.id,
            "is_pull_request": iss.pull_request.isNotNull(), "comment_id": cm.id,
            "author_association": cm.author_association, "body_length": F.length(cm.body)}),
        "pull_request_review_events": ("PullRequestReviewEvent", {
            "action": p.action, "pr_number": pr.number, "pr_id": pr.id, "review_id": rv.id,
            "review_state": rv.state, "author_association": rv.author_association, "submitted_at": rv.submitted_at}),
        "pull_request_review_comment_events": ("PullRequestReviewCommentEvent", {
            "action": p.action, "pr_number": pr.number, "pr_id": pr.id, "comment_id": cm.id,
            "review_id": cm.pull_request_review_id, "in_reply_to_id": cm.in_reply_to_id, "path": cm.path,
            "author_association": cm.author_association, "body_length": F.length(cm.body)}),
        "fork_events": ("ForkEvent", {
            "forkee_id": p.forkee.id, "forkee_full_name": p.forkee.full_name,
            "forkee_owner_id": p.forkee.owner.id, "forkee_owner_login": p.forkee.owner.login}),
        "create_events": ("CreateEvent", {
            "ref": p.ref, "ref_type": p.ref_type, "master_branch": p.master_branch,
            "description": p.description, "pusher_type": p.pusher_type}),
        "delete_events": ("DeleteEvent", {"ref": p.ref, "ref_type": p.ref_type, "pusher_type": p.pusher_type}),
        "release_events": ("ReleaseEvent", {
            "action": p.action, "release_id": p.release.id, "tag_name": p.release.tag_name, "name": p.release["name"],  # .name is a Column method
            "draft": p.release.draft, "prerelease": p.release.prerelease, "published_at": p.release.published_at,
            "asset_count": length(p.release.assets)}),
    }


# No payload worth keeping: WatchEvent (action is always "started"), PublicEvent (empty payload)
NO_PAYLOAD = {"WatchEvent", "PublicEvent"}  # + every type that has its own table

COMMON = ["id", "created_at", "event_date", "actor_id", "actor_login", "repo_id", "repo_name"]


def ensure(spark, table, df):
    if not spark.catalog.tableExists(table):
        df.limit(0).writeTo(table).partitionedBy(F.days("created_at")).create()


def merge(spark, table, df):
    """Insert rows whose id is not in the table yet; returns rows actually added."""
    ensure(spark, table, df)

    def last():
        return spark.sql(f"SELECT snapshot_id, summary FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()

    before = last()
    df.createOrReplaceTempView("_src")
    spark.sql(f"""MERGE INTO {table} t USING _src s
                  ON t.id = s.id AND t.event_date = s.event_date
                  WHEN NOT MATCHED THEN INSERT *""")
    after = last()
    if after is None or (before is not None and after.snapshot_id == before.snapshot_id):
        return 0  # nothing new -> no commit
    return int(after.summary.get("added-records", 0))


def process_day(spark, raw_root, day, ns):
    path = f"{raw_root}/{day:%Y/%m/%d}/*.json.gz"
    specs = tables()
    no_payload = NO_PAYLOAD | {t for t, _ in specs.values()}
    e = F.col("e")
    reason = (F.when(e.isNull() | e.id.isNull(), "unparseable_or_no_id")
              .when(e.id.cast("long").isNull(), "non_numeric_id")
              .when(e.type.isNull(), "no_type")
              .when(e.created_at.isNull(), "no_created_at"))
    # One gz hour file = one partition (~750 MB of JSON). Keep the raw line only for rejects, and cache on
    # disk: caching raw lines in memory OOMs a 2 GB executor.
    staged = (spark.read.text(path)
              .select(F.input_file_name().alias("source_file"), "value", F.from_json("value", EVENT).alias("e"))
              .select("source_file", reason.alias("reject_reason"),
                      F.when(reason.isNotNull(), F.substring("value", 1, 2000)).alias("value"),
                      e.id.cast("long").alias("id"), e.type.alias("type"), e.created_at.alias("created_at"),
                      F.to_date(e.created_at).alias("event_date"),
                      e.actor.id.alias("actor_id"), e.actor.login.alias("actor_login"),
                      e.repo.id.alias("repo_id"), e.repo["name"].alias("repo_name"),
                      e.org.id.alias("org_id"), e.org.login.alias("org_login"), e.public.alias("public"),
                      F.when(~e.type.isin(*no_payload), F.get_json_object("value", "$.payload")).alias("payload_json"),
                      e.payload.alias("payload"))
              .persist(StorageLevel.DISK_ONLY))

    by_reason = {r.reject_reason: r["count"] for r in staged.groupBy("reject_reason").count().collect()}
    m = {"date": str(day), "raw_lines": sum(by_reason.values())}
    m["rejected"] = {k: v for k, v in by_reason.items() if k is not None}

    rejects = (staged.where("reject_reason IS NOT NULL")
               .select(F.lit(day).alias("batch_date"), "source_file", "reject_reason", "value"))
    rej_table = f"{ns}.rejected_lines"
    if not spark.catalog.tableExists(rej_table):
        rejects.limit(0).writeTo(rej_table).create()
    spark.sql(f"DELETE FROM {rej_table} WHERE batch_date = DATE'{day}'")
    rejects.writeTo(rej_table).append()

    good = (staged.where("reject_reason IS NULL").drop("source_file", "reject_reason", "value")
            .dropDuplicates(["id"]).persist(StorageLevel.DISK_ONLY))
    m["valid_unique"] = good.count()
    m["duplicates_in_batch"] = by_reason.get(None, 0) - m["valid_unique"]
    staged.unpersist()

    added = {"events": merge(spark, f"{ns}.events", good.drop("payload"))}
    for table, (etype, cols) in specs.items():
        df = good.where(F.col("type") == etype).select(*COMMON, *[c.alias(n) for n, c in cols.items()])
        added[table] = merge(spark, f"{ns}.{table}", df)
    m["added"] = added
    runs = f"{ns}.ingest_runs"  # read by data_quality.py
    row = spark.createDataFrame([(day, json.dumps(m))], "batch_date DATE, metrics STRING")
    if not spark.catalog.tableExists(runs):
        row.limit(0).writeTo(runs).create()
    spark.sql(f"DELETE FROM {runs} WHERE batch_date = DATE'{day}'")
    row.writeTo(runs).append()
    good.unpersist()
    print("METRICS " + json.dumps(m), flush=True)
    return m


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", help="YYYY-MM-DD (same as --start X --end X)")
    ap.add_argument("--dates", help="Comma-separated YYYY-MM-DD list (for non-contiguous sample days)")
    ap.add_argument("--start")
    ap.add_argument("--end")
    ap.add_argument("--raw", default="s3a://raw/gharchive")
    ap.add_argument("--namespace", default="lake.curated")
    a = ap.parse_args(argv)
    if a.dates:
        days = [date.fromisoformat(s.strip()) for s in a.dates.split(",") if s.strip()]
    else:
        start = date.fromisoformat(a.date or a.start)
        end = date.fromisoformat(a.date or a.end or a.start)
        days, d = [], start
        while d <= end:
            days.append(d)
            d += timedelta(days=1)

    spark = get_spark("parse-events")
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {a.namespace}")
    out = [process_day(spark, a.raw, d, a.namespace) for d in days]
    print("PARSE_EVENTS_OK", flush=True)
    return out


if __name__ == "__main__":
    main()
