"""W1 dataset survey.

  local  : per-hour gz size, uncompressed size, event count, event-type counts, payload keys per type
  remote : gz size of hour 12 on the 1st and 15th of every month (HEAD only) to size a multi-month scope

    python experiments/dataset-survey/survey.py local data/raw/2024/01/10 > experiments/dataset-survey/local-2024-01-10.json
    python experiments/dataset-survey/survey.py remote 2023 2025         > experiments/dataset-survey/remote-sizes.json
"""
import glob
import gzip
import json
import os
import sys
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor


def local(folder):
    hours, types, keys, bad = [], Counter(), defaultdict(Counter), 0
    for path in sorted(glob.glob(f"{folder}/*.json.gz"), key=lambda p: int(p.rsplit("-", 1)[1].split(".")[0])):
        n = raw = 0
        with gzip.open(path, "rb") as f:
            for line in f:
                raw += len(line)
                try:
                    e = json.loads(line)
                except ValueError:
                    bad += 1
                    continue
                n += 1
                types[e.get("type")] += 1
                keys[e.get("type")].update((e.get("payload") or {}).keys())
        hours.append({"file": os.path.basename(path), "gz_bytes": os.path.getsize(path),
                      "raw_bytes": raw, "events": n})
        print(hours[-1], file=sys.stderr)
    tot = {k: sum(h[k] for h in hours) for k in ("gz_bytes", "raw_bytes", "events")}
    return {"hours": hours, "total": tot, "bad_lines": bad,
            "compression_ratio": round(tot["raw_bytes"] / tot["gz_bytes"], 2),
            "types": dict(types.most_common()),
            "payload_keys": {t: dict(c.most_common()) for t, c in keys.items()}}


def head_size(day):
    req = urllib.request.Request(f"https://data.gharchive.org/{day}-12.json.gz", method="HEAD",
                                 headers={"User-Agent": "bdsp-survey/1.0"})
    try:
        return day, int(urllib.request.urlopen(req, timeout=30).headers["Content-Length"])
    except Exception as e:
        return day, str(e)


def remote(y0, y1):
    days = [f"{y}-{m:02d}-{d:02d}" for y in range(y0, y1 + 1) for m in range(1, 13) for d in (1, 15)]
    with ThreadPoolExecutor(16) as p:
        return dict(p.map(head_size, days))


if __name__ == "__main__":
    mode = sys.argv[1]
    out = local(sys.argv[2]) if mode == "local" else remote(int(sys.argv[2]), int(sys.argv[3]))
    print(json.dumps(out, indent=1))
