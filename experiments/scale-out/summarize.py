"""results.csv -> Markdown table: median query time, speedup and efficiency vs the smallest executor count."""
import csv
import statistics
import sys

rows = list(csv.DictReader(open(sys.argv[1])))
by = {}
for r in rows:
    by.setdefault(int(r["executors"]), []).append(r)
base_n = min(by)
base = statistics.median(float(r["query_seconds"]) for r in by[base_n])
print("| executors | runs | query s (median) | min | max | app s (median) | speedup | efficiency |")
print("|---|---|---|---|---|---|---|---|")
for n, rs in sorted(by.items()):
    q = [float(r["query_seconds"]) for r in rs]
    med = statistics.median(q)
    app = statistics.median(float(r["app_seconds"]) for r in rs)
    s = base / med
    print(f"| {n} | {len(q)} | {med:.1f} | {min(q):.1f} | {max(q):.1f} | {app:.0f} | {s:.2f} | {s / (n / base_n):.0%} |")
same = len({(r["checksum"], r["result_rows"]) for r in rows}) == 1
print(f"\nSame result in every run: {'yes' if same else 'NO - investigate'}")
