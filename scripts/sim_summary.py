"""Aggregate complete, independent seed records. Incomplete passes are errors."""
import collections
import json
import pathlib
import sys


def aggregate(rows, count, events):
    rows = sorted(rows, key=lambda r: r['seed'])
    if [r["seed"] for r in rows] != list(range(1, count + 1)):
        raise ValueError("missing or repeated seed")
    faults, violations, totals = (collections.Counter() for _ in range(3))
    first, passes = None, 0
    for r in rows:
        failed = r.get("violation") or ("PorcupineTimeout" if r.get("timeouts") else "")
        if failed:
            violations[failed] += 1
            if first is None:
                first = {k: r[k] for k in ("seed", "events", "failure", "violation") if k in r}
        else:
            if r["events"] < events or not all(r.get(k, 0) for k in ("account_ops", "register_ops", "histories")):
                raise ValueError("incomplete pass for seed %d" % r["seed"])
            passes += 1
        faults.update(r["faults"])
        totals.update({k: v for k, v in r.items() if isinstance(v, int) and k not in ("seed", "nodes")})
    return {"seeds": count, "events_per_seed": events, "passes": passes, "totals": dict(totals),
            "faults": dict(faults), "violations": dict(violations), "first_failure": first}


if __name__ == "__main__":
    root = pathlib.Path(sys.argv[1])
    count, events = map(int, sys.argv[2:4])
    tag = sys.argv[4]
    records = [json.loads(line) for p in sorted(root.glob("part-*.jsonl")) for line in p.read_text().splitlines()]
    result = aggregate(records, count, events)
    result["tag"] = tag
    result["workers"] = len(list(root.glob("part-*.jsonl")))
    text = json.dumps(result, indent=2, sort_keys=True)
    print(text)
    (root / "summary.json").write_text(text + "\n")
    if not tag and result["passes"] != count:
        sys.exit(1)
    if tag and not any(k not in ("internal", "liveness", "PorcupineTimeout") for k in result["violations"]):
        sys.exit("no safety violation detected")
