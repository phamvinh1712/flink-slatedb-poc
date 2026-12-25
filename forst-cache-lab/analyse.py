import csv
import sys


def load(path):
    rows = []
    with open(path) as f:
        for r in csv.DictReader(f):
            try:
                rows.append(
                    {
                        "t": int(r["elapsed"]),
                        "disk": int(r["cache_bytes"] or 0),
                        "files": int(r["cache_files"] or 0),
                        "hit": int(r["hit"] or 0),
                        "miss": int(r["miss"] or 0),
                        "load": int(r["loadback"] or 0),
                        "evict": int(r["evict"] or 0),
                        "used": int(r["usedBytes"] or 0),
                        "state": r.get("job_state") or "?",
                        "restarts": int(r.get("restarts") or 0),
                    }
                )
            except ValueError:
                continue
    return [r for r in rows if r["used"] > 0]


def per_minute(rows, key, window=60):
    out = []
    for i, r in enumerate(rows):
        j = i
        while j > 0 and r["t"] - rows[j - 1]["t"] < window:
            j -= 1
        dt = r["t"] - rows[j]["t"]
        if dt >= window * 0.7:
            out.append((r["t"], (r[key] - rows[j][key]) * 60.0 / dt))
    return out


for path in sys.argv[1:]:
    rows = load(path)
    if not rows:
        print(f"{path}: no usable samples")
        continue
    limit = 16 * 1024 * 1024
    over = [r for r in rows if r["disk"] > r["used"]]
    print(f"\n===== {path}  ({len(rows)} samples, {rows[-1]['t']}s) =====")
    print(f"  loadback total {rows[-1]['load']}   evict total {rows[-1]['evict']}")
    print(f"  hit {rows[-1]['hit']}  miss {rows[-1]['miss']}")
    bad = [r for r in rows if r["state"] not in ("RUNNING", "?")]
    print(f"  non-RUNNING samples: {len(bad)}/{len(rows)}  restart ticks {rows[-1]['restarts']}")
    print(f"  usedBytes  max {max(r['used'] for r in rows)/1e6:.2f} MB   limit {limit/1e6:.2f} MB")
    print(f"  disk bytes max {max(r['disk'] for r in rows)/1e6:.2f} MB   files max {max(r['files'] for r in rows)}")
    print(f"  samples with disk > accounting: {len(over)}/{len(rows)}")
    if over:
        worst = max(over, key=lambda r: r["disk"] - r["used"])
        print(f"    worst overhang {(worst['disk']-worst['used'])/1e6:.2f} MB at t={worst['t']}s")
    exceed = [r for r in rows if r["disk"] > limit]
    print(f"  samples with disk over the configured limit: {len(exceed)}/{len(rows)}")
    if exceed:
        w = max(exceed, key=lambda r: r["disk"])
        print(f"    worst {w['disk']/1e6:.2f} MB at t={w['t']}s ({w['disk']/limit:.2f}x limit)")

    lb = per_minute(rows, "load")
    ev = per_minute(rows, "evict")
    print("  loadback/min then evict/min, sampled every ~60s:")
    for k in range(0, len(lb), max(1, len(lb) // 12)):
        t = lb[k][0]
        e = next((v for tt, v in ev if tt == t), float("nan"))
        print(f"    t={t:5d}s  loadback {lb[k][1]:7.1f}/min  evict {e:7.1f}/min")
    tail = [v for _, v in lb[-3:]]
    head = [v for _, v in lb[: max(1, len(lb) // 3)]]
    if head and tail:
        print(f"  early loadback rate {sum(head)/len(head):.1f}/min -> final {sum(tail)/len(tail):.1f}/min")
