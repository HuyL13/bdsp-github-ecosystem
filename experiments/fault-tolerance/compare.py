"""compare.py BASELINE_LOG KILL_LOG BASE_SECONDS KILL_SECONDS KILL_STATE -> Markdown summary."""
import json
import sys


def read(path):
    with open(path, encoding="utf-8", errors="replace") as f:
        return [json.loads(line[6:]) for line in f if line.startswith("BENCH {")]


base, kill = read(sys.argv[1]), read(sys.argv[2])
print("| run | state | app seconds | iteration seconds |")
print("|---|---|---|---|")
for name, state, secs, m in [("baseline", "COMPLETED", sys.argv[3], base), ("kill", sys.argv[5], sys.argv[4], kill)]:
    print(f"| {name} | {state} | {secs} | {' / '.join(str(x['seconds']) for x in m)} |")
res = lambda m: {(x["result_rows"], x["checksum"]) for x in m}  # noqa: E731
same = len(base) == len(kill) > 0 and res(base) == res(kill) and len(res(base)) == 1
print(f"\nResults identical to baseline: {'yes' if same else 'NO - investigate'}")
