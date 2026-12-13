"""Download GH Archive hourly files to a local folder or to MinIO/S3, unchanged.

    python ingestion/downloader.py --start 2024-01-10T00 --end 2024-01-10T23 --dest data/raw
    python ingestion/downloader.py --start 2024-01-10 --end 2024-01-16 --dest s3://raw/gharchive

--start/--end are inclusive; a bare date means the whole day (hours 0..23).
Layout: <dest>/YYYY/MM/DD/YYYY-MM-DD-H.json.gz (the GH Archive file name, hour without leading zero).

- Idempotent: a file already at the destination with the source MD5 is skipped (S3: metadata `md5`).
- Checksum: MD5 of the downloaded bytes must equal the `x-goog-hash: md5=` header of data.gharchive.org.
- Retry with exponential backoff; 404 (hour never published) is recorded as missing, not retried.
- One JSON line per file appended to --log (default: <dest>/_manifest.jsonl locally, ./manifest.jsonl for S3).
  The process exits 1 if any file failed, so a K8s Job shows up as failed.

S3 credentials/endpoint from env: S3_ENDPOINT, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY (same as bdsp_spark).
"""
import argparse
import base64
import hashlib
import json
import os
import sys
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

BASE_URL = "https://data.gharchive.org"
CHUNK = 1 << 20
UA = {"User-Agent": "bdsp-hieuwnloader/1.0"}  # default Python-urllib UA gets HTTP 403


def parse_hour(s: str, end: bool) -> datetime:
    if "T" in s:
        return datetime.strptime(s, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    d = datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return d + timedelta(hours=23) if end else d


def hours(start: datetime, end: datetime):
    t = start
    while t <= end:
        yield t
        t += timedelta(hours=1)


def file_name(t: datetime) -> str:
    return f"{t:%Y-%m-%d}-{t.hour}.json.gz"


def rel_path(t: datetime) -> str:
    return f"{t:%Y/%m/%d}/{file_name(t)}"


class LocalSink:
    def __init__(self, root):
        self.root = root

    def existing_md5(self, rel):
        p = os.path.join(self.root, rel)
        side = p + ".md5"
        if os.path.exists(p) and os.path.exists(side):
            return open(side).read().strip()
        return None

    def put(self, rel, tmp_path, md5):
        p = os.path.join(self.root, rel)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        os.replace(tmp_path, p)  # atomic: a crash never leaves a half file under the final name
        with open(p + ".md5", "w") as f:
            f.write(md5)


class S3Sink:
    def __init__(self, url):
        import boto3  # only needed for s3:// destinations
        from botocore.config import Config

        bucket, _, prefix = url[len("s3://"):].partition("/")
        self.bucket, self.prefix = bucket, prefix.strip("/")
        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.environ.get("S3_ENDPOINT", "http://minio.bdsp.svc.cluster.local:9000"),
            region_name=os.environ.get("AWS_REGION", "us-east-1"),
            config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
        )

    def key(self, rel):
        return f"{self.prefix}/{rel}" if self.prefix else rel

    def existing_md5(self, rel):
        try:
            return self.s3.head_object(Bucket=self.bucket, Key=self.key(rel))["Metadata"].get("md5")
        except self.s3.exceptions.ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                return None
            raise

    def put(self, rel, tmp_path, md5):
        self.s3.upload_file(tmp_path, self.bucket, self.key(rel),
                            ExtraArgs={"Metadata": {"md5": md5}, "ContentType": "application/gzip"})
        os.remove(tmp_path)


def source_md5(headers) -> str | None:
    for v in headers.get_all("x-goog-hash") or []:
        for part in v.split(","):
            k, _, val = part.strip().partition("=")
            if k == "md5":
                return base64.b64decode(val + "=" * (-len(val) % 4)).hex()
    return None


def fetch(t, sink, retries, tmp_dir):
    rel, url = rel_path(t), f"{BASE_URL}/{file_name(t)}"
    rec = {"hour": f"{t:%Y-%m-%dT%H}", "path": rel, "url": url}
    for attempt in range(1, retries + 1):
        tmp = None
        try:
            head = urllib.request.urlopen(urllib.request.Request(url, method="HEAD", headers=UA), timeout=60)
            expected = source_md5(head.headers)
            have = sink.existing_md5(rel)
            if have and have == expected:
                return {**rec, "status": "skipped", "md5": have}

            t0 = time.time()
            h = hashlib.md5()
            size = 0
            fd, tmp = tempfile.mkstemp(dir=tmp_dir, suffix=".part")
            with os.fdopen(fd, "wb") as out, urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120) as r:
                while chunk := r.read(CHUNK):
                    h.update(chunk)
                    out.write(chunk)
                    size += len(chunk)
            md5 = h.hexdigest()
            if expected and md5 != expected:
                raise IOError(f"md5 mismatch: got {md5}, expected {expected}")
            sink.put(rel, tmp, md5)
            return {**rec, "status": "ok", "bytes": size, "md5": md5,
                    "seconds": round(time.time() - t0, 2), "attempts": attempt}
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return {**rec, "status": "missing"}
            err = f"HTTP {e.code}"
        except Exception as e:  # network reset, timeout, md5 mismatch, S3 error
            err = f"{type(e).__name__}: {e}"
        finally:
            if tmp and os.path.exists(tmp):
                os.remove(tmp)
        if attempt < retries:
            time.sleep(min(2 ** attempt, 60))
    return {**rec, "status": "failed", "error": err, "attempts": retries}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", required=True, help="YYYY-MM-DD or YYYY-MM-DDTHH (UTC)")
    ap.add_argument("--end", help="inclusive, default = --start")
    ap.add_argument("--dest", required=True, help="local folder or s3://bucket/prefix")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--retries", type=int, default=5)
    ap.add_argument("--log", help="manifest JSONL path")
    a = ap.parse_args(argv)

    start, end = parse_hour(a.start, False), parse_hour(a.end or a.start, True)
    s3 = a.dest.startswith("s3://")
    sink = S3Sink(a.dest) if s3 else LocalSink(a.dest)
    log_path = a.log or ("manifest.jsonl" if s3 else os.path.join(a.dest, "_manifest.jsonl"))
    os.makedirs(os.path.dirname(os.path.abspath(log_path)), exist_ok=True)
    tmp_dir = tempfile.gettempdir() if s3 else a.dest

    counts = {}
    with ThreadPoolExecutor(a.workers) as pool, open(log_path, "a") as log:
        for rec in pool.map(lambda t: fetch(t, sink, a.retries, tmp_dir), hours(start, end)):
            counts[rec["status"]] = counts.get(rec["status"], 0) + 1
            log.write(json.dumps(rec) + "\n")
            log.flush()
            print(json.dumps(rec), flush=True)
    print("SUMMARY", json.dumps(counts), flush=True)
    return 1 if counts.get("failed") else 0


if __name__ == "__main__":
    sys.exit(main())
