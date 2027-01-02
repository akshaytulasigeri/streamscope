"""Synthetic OTT data generator for StreamScope.

Produces JSON Lines files (and one content-catalog CSV) with deliberate data problems
so the pipeline has real work to do:
  * duplicate events          (dedup / idempotency demos)
  * bad records               (expectations / quarantine demos)
  * late-arriving events      (watermark / late-data demos)
  * schema drift              (Auto Loader schema-evolution demo: new column from --drift-from)
  * skewed content popularity (a few "hot" titles -> skewed joins for the performance demo)

All data is synthetic. No real subscriber, Sling or DISH data is used anywhere.

Usage (local):
    python -m data_generator.generate --out ./data/raw --batches 5 --rows 100000
Usage (Databricks notebook, writing straight to a Unity Catalog Volume):
    from data_generator.generate import main
    main(["--out", "/Volumes/streamscope/landing/raw", "--batches", "5", "--rows", "200000"])
"""
import argparse
import csv
import json
import os
import random
import uuid
from datetime import datetime, timedelta

REGIONS = ["IN-KA", "IN-MH", "IN-DL", "IN-TN", "US-CA", "US-TX"]
PLANS = ["basic", "standard", "premium"]
GENRES = ["Drama", "Comedy", "Action", "Sports", "News", "Kids", "Documentary", "Thriller"]
DEVICES = ["tv", "mobile", "web", "tablet"]
EVENT_TYPES = ["start", "heartbeat", "stop"]
OS_NAMES = ["android", "ios", "roku", "fire", "webos"]


def _write_jsonl(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def make_content_catalog(n_content, rng):
    rows = []
    for cid in range(1, n_content + 1):
        rows.append({
            "content_id": cid,
            "title": f"Title {cid:05d}",
            "genre": rng.choice(GENRES),
            "content_type": rng.choice(["movie", "series", "live"]),
            "release_year": rng.randint(1995, 2026),
        })
    return rows


def viewing_batch(batch_id, n, cfg, rng):
    """One batch = one day of viewing events (plus a few late events from earlier days)."""
    day_start = cfg["start"] + timedelta(days=batch_id - 1)
    rows = []
    for _ in range(n):
        content = (int(rng.paretovariate(1.2)) % cfg["content"]) + 1  # skewed popularity
        ts = day_start + timedelta(seconds=rng.randint(0, 86399))
        row = {
            "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "subscriber_id": rng.randint(1, cfg["subs"]),
            "content_id": content,
            "channel_id": rng.randint(1, cfg["channels"]),
            "event_type": rng.choice(EVENT_TYPES),
            "event_ts": ts.isoformat(),
            "watch_seconds": rng.randint(0, 7200),
            "device_type": rng.choice(DEVICES),
            "region": rng.choice(REGIONS),
        }
        if cfg["drift_from"] and batch_id >= cfg["drift_from"]:
            row["device_os"] = rng.choice(OS_NAMES)  # schema drift: new column
        rows.append(row)

    # late-arriving events: timestamps 1-3 days before this batch's day
    for r in rng.sample(rows, k=max(1, int(n * cfg["late_rate"]))):
        r["event_ts"] = (day_start - timedelta(days=rng.randint(1, 3),
                                               seconds=rng.randint(0, 86399))).isoformat()

    # duplicates: exact copies (same event_id)
    dups = [dict(r) for r in rng.sample(rows, k=max(1, int(n * cfg["dup_rate"])))]
    rows.extend(dups)

    # bad records (modify copies in place for a random subset)
    for r in rng.sample(rows, k=max(1, int(n * cfg["bad_rate"]))):
        kind = rng.choice(["null_subscriber", "negative_watch", "null_ts"])
        if kind == "null_subscriber":
            r["subscriber_id"] = None
        elif kind == "negative_watch":
            r["watch_seconds"] = -1
        else:
            r["event_ts"] = None

    rng.shuffle(rows)
    return rows


def ad_batch(batch_id, n, cfg, rng):
    day_start = cfg["start"] + timedelta(days=batch_id - 1)
    rows = []
    for _ in range(n):
        ts = day_start + timedelta(seconds=rng.randint(0, 86399))
        rows.append({
            "impression_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "subscriber_id": rng.randint(1, cfg["subs"]),
            "content_id": (int(rng.paretovariate(1.2)) % cfg["content"]) + 1,
            "ad_id": rng.randint(1, 400),
            "ad_break_id": rng.randint(1, 20),
            "event_ts": ts.isoformat(),
            "ad_duration_s": rng.choice([15, 30, 45, 60]),
            "completed": rng.random() < 0.85,
            "region": rng.choice(REGIONS),
        })
    rows.extend(dict(r) for r in rng.sample(rows, k=max(1, int(n * cfg["dup_rate"]))))
    rng.shuffle(rows)
    return rows


def subscriber_changes(batch_id, cfg, rng):
    """Batch 1 = all INSERTs. Later batches = plan/region UPDATEs and a few DELETEs."""
    ts = (cfg["start"] + timedelta(days=batch_id - 1, hours=1)).isoformat()
    rows = []
    if batch_id == 1:
        for sid in range(1, cfg["subs"] + 1):
            rows.append({"subscriber_id": sid, "plan": rng.choice(PLANS),
                         "region": rng.choice(REGIONS),
                         "email": f"user{sid}@example.com",
                         "op": "INSERT", "seq_ts": ts})
        return rows
    changed = rng.sample(range(1, cfg["subs"] + 1), k=max(1, int(cfg["subs"] * 0.02)))
    for sid in changed:
        rows.append({"subscriber_id": sid, "plan": rng.choice(PLANS),
                     "region": rng.choice(REGIONS),
                     "email": f"user{sid}@example.com",
                     "op": "UPDATE", "seq_ts": ts})
    for sid in rng.sample(range(1, cfg["subs"] + 1), k=max(1, int(cfg["subs"] * 0.002))):
        rows.append({"subscriber_id": sid, "plan": None, "region": None,
                     "email": None, "op": "DELETE", "seq_ts": ts})
    return rows


def main(argv=None):
    p = argparse.ArgumentParser(description="StreamScope synthetic data generator")
    p.add_argument("--out", required=True, help="Output root (local dir or /Volumes/... path)")
    p.add_argument("--batches", type=int, default=5)
    p.add_argument("--rows", type=int, default=100_000, help="Viewing events per batch")
    p.add_argument("--subs", type=int, default=20_000)
    p.add_argument("--content", type=int, default=3_000)
    p.add_argument("--channels", type=int, default=50)
    p.add_argument("--drift-from", type=int, default=4,
                   help="First batch that includes the new device_os column (0 = never)")
    p.add_argument("--dup-rate", type=float, default=0.02)
    p.add_argument("--bad-rate", type=float, default=0.01)
    p.add_argument("--late-rate", type=float, default=0.03)
    p.add_argument("--start-date", default="2026-01-01")
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args(argv)

    cfg = {"subs": a.subs, "content": a.content, "channels": a.channels,
           "drift_from": a.drift_from, "dup_rate": a.dup_rate, "bad_rate": a.bad_rate,
           "late_rate": a.late_rate, "start": datetime.fromisoformat(a.start_date)}

    summary = {"viewing_events": 0, "ad_impressions": 0, "subscriber_changes": 0}

    # content catalog (CSV, loaded later with COPY INTO)
    cat_rng = random.Random(a.seed)
    catalog = make_content_catalog(a.content, cat_rng)
    cat_path = os.path.join(a.out, "content_catalog", "content_catalog.csv")
    os.makedirs(os.path.dirname(cat_path), exist_ok=True)
    with open(cat_path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(catalog[0].keys()))
        w.writeheader()
        w.writerows(catalog)

    for b in range(1, a.batches + 1):
        rng = random.Random(a.seed * 1000 + b)  # deterministic per batch
        v = viewing_batch(b, a.rows, cfg, rng)
        _write_jsonl(os.path.join(a.out, "viewing_events", f"batch_{b:03d}", "events.jsonl"), v)
        ads = ad_batch(b, max(1, a.rows // 3), cfg, rng)
        _write_jsonl(os.path.join(a.out, "ad_impressions", f"batch_{b:03d}", "ads.jsonl"), ads)
        subs = subscriber_changes(b, cfg, rng)
        _write_jsonl(
            os.path.join(a.out, "subscriber_changes", f"batch_{b:03d}", "subs.jsonl"), subs)
        summary["viewing_events"] += len(v)
        summary["ad_impressions"] += len(ads)
        summary["subscriber_changes"] += len(subs)

    print("Generated:", summary, "->", a.out)
    return summary


if __name__ == "__main__":
    main()
