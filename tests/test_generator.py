import json
import os

from data_generator.generate import main


def _read(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def _run(tmp_path, seed=7):
    return main(["--out", str(tmp_path), "--batches", "4", "--rows", "400",
                 "--subs", "200", "--content", "50", "--drift-from", "3", "--seed", str(seed)])


def test_files_are_created(tmp_path):
    _run(tmp_path)
    for src in ["viewing_events", "ad_impressions", "subscriber_changes"]:
        assert os.path.isdir(tmp_path / src)
    assert os.path.exists(tmp_path / "content_catalog" / "content_catalog.csv")


def test_schema_drift_only_from_configured_batch(tmp_path):
    _run(tmp_path)
    b1 = _read(tmp_path / "viewing_events" / "batch_001" / "events.jsonl")
    b3 = _read(tmp_path / "viewing_events" / "batch_003" / "events.jsonl")
    assert all("device_os" not in r for r in b1)
    assert all("device_os" in r for r in b3)


def test_duplicates_and_bad_records_exist(tmp_path):
    _run(tmp_path)
    rows = _read(tmp_path / "viewing_events" / "batch_001" / "events.jsonl")
    ids = [r["event_id"] for r in rows]
    assert len(ids) > len(set(ids))  # duplicates present
    bad = [r for r in rows if r["subscriber_id"] is None
           or r["watch_seconds"] < 0 or r["event_ts"] is None]
    assert len(bad) > 0


def test_generation_is_deterministic(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    main(["--out", str(a), "--batches", "1", "--rows", "300", "--subs", "100",
          "--content", "30", "--seed", "11"])
    main(["--out", str(b), "--batches", "1", "--rows", "300", "--subs", "100",
          "--content", "30", "--seed", "11"])
    fa = (a / "viewing_events" / "batch_001" / "events.jsonl").read_text()
    fb = (b / "viewing_events" / "batch_001" / "events.jsonl").read_text()
    assert fa == fb


def test_subscriber_changes_have_ops(tmp_path):
    _run(tmp_path)
    b1 = _read(tmp_path / "subscriber_changes" / "batch_001" / "subs.jsonl")
    b2 = _read(tmp_path / "subscriber_changes" / "batch_002" / "subs.jsonl")
    assert {r["op"] for r in b1} == {"INSERT"}
    assert {r["op"] for r in b2} <= {"UPDATE", "DELETE"}
