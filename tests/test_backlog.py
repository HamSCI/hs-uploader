"""backlog.summarize() — the honest upload-backlog export.

``pending_uploads`` MIN(queued_at)/COUNT(*) on the sigmond sink are
retention measures, not backlog (wsprdaemon's transport never
DELETEs; a 24h trim timer pins them).  The watermark store's
``deliverable_count`` / ``dead_letter_count`` / ``all_cursors`` are
the only true backlog measures.  ``backlog.summarize()`` exports them
as a stable, read-only JSON-able dict for a monitoring assembler that
must never mistake "I could not read the store" for "there is no
backlog."

Each test opens its own ``SqliteWatermarkStore`` fixture, closes it,
then calls ``summarize()`` against the resulting file — mirroring the
pattern in ``test_cli.py`` and ``test_watermark_sqlite.py``.
"""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
from pathlib import Path

from hs_uploader.backlog import summarize
from hs_uploader.watermark import SqliteWatermarkStore

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC = str(REPO_ROOT / "src")


def _seed_populated(path: Path) -> None:
    store = SqliteWatermarkStore(path)
    try:
        store._write_cursor(
            "ch:wspr.spots", "wsprnet", "wspr.spots",
            cursor=b'{"time":"2026-05-08","tiebreak":"42"}',
            last_ack="2026-05-08T12:00:00+00:00",
        )
        store._write_cursor(
            "ch:psk.spots", "pskreporter", "psk.spots",
            cursor=b"cursor-bytes",
            last_ack="2026-05-09T00:00:00+00:00",
        )
        # Two queued deliverables for the wsprnet pipeline.
        for i in range(2):
            store.enqueue_deliverable(
                pipeline="wsprnet",
                payload_blob=f"payload-{i}".encode(),
                enqueued_at="2026-05-08T12:00:00+00:00",
                next_attempt_at="2026-05-08T12:05:00+00:00",
            )
        # One dead-letter for a different pipeline (pskreporter) that
        # has no queued deliverables of its own.
        store.send_to_dead_letter(
            ts="2026-05-08T13:00:00+00:00",
            pipeline="pskreporter",
            payload_blob=b"dead payload",
            final_error="server returned 500",
        )
    finally:
        store.close()


def _seed_empty(path: Path) -> None:
    SqliteWatermarkStore(path).close()


# ---- populated store ----------------------------------------------------


def test_populated_store_counts_per_pipeline(tmp_path):
    db = tmp_path / "wm.db"
    _seed_populated(db)

    result = summarize(db)

    assert result["readable"] is True
    by_name = {p["name"]: p for p in result["pipelines"]}
    assert by_name["wsprnet"]["deliverable_count"] == 2
    assert by_name["wsprnet"]["dead_letter_count"] == 0
    assert by_name["pskreporter"]["deliverable_count"] == 0
    assert by_name["pskreporter"]["dead_letter_count"] == 1


def test_populated_store_cursors_mirror_all_cursors(tmp_path):
    db = tmp_path / "wm.db"
    _seed_populated(db)
    store = SqliteWatermarkStore(db)
    try:
        expected = [dict(row) for row in store.all_cursors()]
    finally:
        store.close()

    result = summarize(db)

    assert result["readable"] is True
    # all_cursors() columns, plus the spec 4.5 marker (empty: nothing superseded)
    assert result["cursors"] == [dict(c, superseded_by=[]) for c in expected]
    # Field names are exactly what all_cursors() returns — no
    # invented "table" key, etc.
    for row in result["cursors"]:
        assert set(row) == {
            "source_id", "dest_id", "table_name", "last_ack", "cursor_len",
            "superseded_by",
        }


# ---- empty store ----------------------------------------------------------


def test_empty_store_is_readable_with_empty_lists(tmp_path):
    db = tmp_path / "wm.db"
    _seed_empty(db)

    result = summarize(db)

    assert result == {"readable": True, "pipelines": [], "cursors": [],
                      "orphaned_dead_letters": 0, "last_send": []}


# ---- failure modes ---------------------------------------------------------


def test_missing_file_is_unreadable_with_reason(tmp_path):
    db = tmp_path / "does-not-exist.db"

    result = summarize(db)

    assert result["readable"] is False
    assert "reason" in result
    assert isinstance(result["reason"], str) and result["reason"]
    assert "pipelines" not in result
    assert "cursors" not in result


def test_chmod_000_file_is_unreadable(tmp_path):
    db = tmp_path / "wm.db"
    _seed_populated(db)
    os.chmod(db, 0o000)
    try:
        if os.access(db, os.R_OK):
            # Running as root (or some sandboxing) makes chmod 000
            # toothless — nothing meaningful to assert here.
            return
        result = summarize(db)
        assert result["readable"] is False
        assert "reason" in result
    finally:
        os.chmod(db, 0o644)


def test_directory_at_path_is_unreadable(tmp_path):
    db = tmp_path / "wm.db"
    db.mkdir()

    result = summarize(db)

    assert result["readable"] is False
    assert "reason" in result


def test_schema_mismatch_is_unreadable(tmp_path):
    import sqlite3

    db = tmp_path / "wm.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE unrelated (x INTEGER)")
    conn.commit()
    conn.close()

    result = summarize(db)

    assert result["readable"] is False
    assert "reason" in result


# ---- never mutates ----------------------------------------------------------


def test_summarize_never_mutates_file(tmp_path):
    db = tmp_path / "wm.db"
    _seed_populated(db)
    before = db.read_bytes()

    summarize(db)

    after = db.read_bytes()
    assert before == after


def test_summarize_on_empty_store_never_mutates_file(tmp_path):
    db = tmp_path / "wm.db"
    _seed_empty(db)
    before = db.read_bytes()

    summarize(db)

    after = db.read_bytes()
    assert before == after


# ---- __main__ CLI (addendum) -----------------------------------------------


def _run_cli(args, env_extra=None):
    env = dict(os.environ)
    env["PYTHONPATH"] = SRC
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        [sys.executable, "-m", "hs_uploader.backlog", *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_cli_populated_db_prints_json_readable_true(tmp_path):
    db = tmp_path / "wm.db"
    _seed_populated(db)

    proc = _run_cli([str(db)])

    assert proc.returncode == 0
    payload = json.loads(proc.stdout)
    assert payload["readable"] is True
    assert proc.stdout.strip().count("\n") == 0  # exactly one JSON line


def test_cli_missing_db_exits_zero_readable_false(tmp_path):
    db = tmp_path / "does-not-exist.db"

    proc = _run_cli([str(db)])

    assert proc.returncode == 0
    payload = json.loads(proc.stdout)
    assert payload["readable"] is False
    assert "reason" in payload


# ── dead-letter age (sigmond v3.72 #1) ───────────────────────────────────
# A dead letter never leaves the store on its own, so a bare count kept a
# station INVALID for good after one bring-up hiccup (K3LR: 376 rows from
# 09-30..10-08 still condemning it on 10-14), and that verdict hid a real
# fault behind it (B4's RX888 off the bus for 10 h on 10-14).  summarize()
# therefore says how many are RECENT and when the newest arrived, so the
# consumer can tell a live fault from history.

from datetime import datetime, timedelta, timezone

NOW = datetime(2026, 10, 14, 12, 0, tzinfo=timezone.utc)


def _seed_dead(path: Path, *stamps: str, pipeline: str = "heartbeat") -> None:
    store = SqliteWatermarkStore(path)
    try:
        for ts in stamps:
            store.send_to_dead_letter(ts=ts, pipeline=pipeline,
                                      payload_blob=b"x", final_error="denied")
    finally:
        store.close()


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def _pipe(result: dict, name: str = "heartbeat") -> dict:
    return {p["name"]: p for p in result["pipelines"]}[name]


def test_old_dead_letters_are_not_recent(tmp_path):
    db = tmp_path / "wm.db"
    old = _iso(NOW - timedelta(days=3))
    _seed_dead(db, old)

    p = _pipe(summarize(db, now=NOW))

    assert p["dead_letter_count"] == 1
    assert p["dead_letter_recent_count"] == 0
    assert p["dead_letter_newest"] == old


def test_dead_letter_inside_the_window_is_recent(tmp_path):
    db = tmp_path / "wm.db"
    _seed_dead(db, _iso(NOW - timedelta(hours=1)))

    assert _pipe(summarize(db, now=NOW))["dead_letter_recent_count"] == 1


def test_window_edge_is_twenty_four_hours(tmp_path):
    db = tmp_path / "wm.db"
    _seed_dead(db, _iso(NOW - timedelta(hours=23, minutes=59)),
               _iso(NOW - timedelta(hours=24, minutes=1)))

    p = _pipe(summarize(db, now=NOW))

    assert p["dead_letter_count"] == 2
    assert p["dead_letter_recent_count"] == 1


def test_mixed_ages_report_the_newest(tmp_path):
    db = tmp_path / "wm.db"
    newest = _iso(NOW - timedelta(minutes=5))
    _seed_dead(db, _iso(NOW - timedelta(days=9)), newest,
               _iso(NOW - timedelta(days=2)))

    p = _pipe(summarize(db, now=NOW))

    assert p["dead_letter_count"] == 3
    assert p["dead_letter_recent_count"] == 1
    assert p["dead_letter_newest"] == newest


def test_unparseable_stamp_counts_as_recent(tmp_path):
    # Never greener than the truth: a row whose age we cannot read is
    # treated as a live fault, not as history.
    db = tmp_path / "wm.db"
    _seed_dead(db, "not-a-time")

    assert _pipe(summarize(db, now=NOW))["dead_letter_recent_count"] == 1


def test_pipeline_without_dead_letters_reports_zero_recent(tmp_path):
    db = tmp_path / "wm.db"
    _seed_populated(db)

    p = _pipe(summarize(db, now=NOW), "wsprnet")

    assert p["dead_letter_recent_count"] == 0
    assert p["dead_letter_newest"] is None


# ---- Task 6: superseded keys, pipeline clients and refusals (spec 4.5) ----

import sqlite3

from hs_uploader.cli import main as cli_main


def _supersede(store, old, new_ids):
    for n in new_ids:
        store._conn.execute(
            "INSERT INTO superseded_keys VALUES (?,?,?,?,?,?,?)",
            (old, "pskreporter", "psk.spots", n, "pskreporter", "psk.spots",
             "2026-10-19T00:00:00+00:00"))
    store._conn.commit()


def test_summarize_marks_superseded_cursor(tmp_path):
    db = tmp_path / "wm.db"
    s = SqliteWatermarkStore(db)
    s._write_cursor("sqlite:psk.spots", "pskreporter", "psk.spots",
                    cursor=b"c", last_ack="2026-10-01T00:00:00+00:00")
    s._write_cursor("sqlite:psk.spots@psk-recorder", "pskreporter", "psk.spots",
                    cursor=b"c", last_ack="2026-10-01T00:00:00+00:00")
    _supersede(s, "sqlite:psk.spots",
               ["sqlite:psk.spots@psk-recorder", "sqlite:psk.spots@meteor-scatter"])
    s.close()
    cur = {c["source_id"]: c for c in summarize(db)["cursors"]}
    assert cur["sqlite:psk.spots"]["superseded_by"] == [
        "sqlite:psk.spots@meteor-scatter", "sqlite:psk.spots@psk-recorder"]
    assert cur["sqlite:psk.spots@psk-recorder"]["superseded_by"] == []


def test_summarize_reports_pipeline_client_and_refusal(tmp_path):
    db = tmp_path / "wm.db"
    s = SqliteWatermarkStore(db)
    s.record_pipeline_states([("grape", "grape", ""),
                              ("psk-recorder-pskreporter", "psk-recorder",
                               "store is version 1; needs 2")])
    s.close()
    out = summarize(db)
    by = {p["name"]: p for p in out["pipelines"]}
    assert by["grape"]["client"] == "grape" and by["grape"]["refused_reason"] == ""
    assert by["psk-recorder-pskreporter"]["client"] == "psk-recorder"
    assert "version 1" in by["psk-recorder-pskreporter"]["refused_reason"]
    assert by["grape"]["dead_letter_count"] == 0


def test_summarize_counts_orphaned_dead_letters(tmp_path):
    db = tmp_path / "wm.db"
    s = SqliteWatermarkStore(db)
    s.record_pipeline_states([("live", "grape", "")])
    for name in ("live", "psk-pskreporter", "psk-pskreporter"):
        s.send_to_dead_letter(ts="2026-05-08T13:00:00+00:00", pipeline=name,
                              payload_blob=b"x", final_error="e")
    s.close()
    assert summarize(db)["orphaned_dead_letters"] == 2


def test_summarize_version1_store_without_new_tables(tmp_path):
    db = tmp_path / "wm.db"
    s = SqliteWatermarkStore(db)
    s._write_cursor("a", "b", "t", cursor=b"c", last_ack="x")
    s.send_to_dead_letter(ts="2026-05-08T13:00:00+00:00", pipeline="p",
                          payload_blob=b"x", final_error="e")
    s._conn.execute("DROP TABLE superseded_keys")
    s._conn.execute("DROP TABLE pipeline_state")
    s._conn.commit()
    s.close()
    os.chmod(db, 0o444)
    out = summarize(db)
    assert out["readable"] is True
    assert out["cursors"][0]["superseded_by"] == []
    assert out["orphaned_dead_letters"] == 0
    assert out["pipelines"][0]["client"] == ""
    conn = sqlite3.connect(db)
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master")}
    conn.close()
    assert "pipeline_state" not in tables and "superseded_keys" not in tables


def test_status_marks_superseded_and_orphans(tmp_path, capsys):
    db = tmp_path / "wm.db"
    s = SqliteWatermarkStore(db)
    s._write_cursor("sqlite:psk.spots", "pskreporter", "psk.spots",
                    cursor=b"c", last_ack="2026-10-01T00:00:00+00:00")
    _supersede(s, "sqlite:psk.spots", ["sqlite:psk.spots@psk-recorder"])
    s.record_pipeline_states([("live", "grape", ""),
                              ("psk-recorder-pskreporter", "psk-recorder",
                               "needs store version 2")])
    s.send_to_dead_letter(ts="2026-05-08T13:00:00+00:00",
                          pipeline="psk-pskreporter", payload_blob=b"x",
                          final_error="e")
    s.close()
    assert cli_main(["--state", str(db), "status"]) == 0
    out = capsys.readouterr().out
    assert "SUPERSEDED by sqlite:psk.spots@psk-recorder" in out
    assert "1 of those dead letter(s)" in out and "orphaned" in out
    assert "psk-recorder-pskreporter" in out and "REFUSED" in out


def test_reset_cursor_refuses_superseded_key(tmp_path, capsys):
    db = tmp_path / "wm.db"
    s = SqliteWatermarkStore(db)
    s._write_cursor("sqlite:psk.spots", "pskreporter", "psk.spots",
                    cursor=b"c", last_ack="2026-10-01T00:00:00+00:00")
    _supersede(s, "sqlite:psk.spots",
               ["sqlite:psk.spots@psk-recorder", "sqlite:psk.spots@meteor-scatter"])
    s.close()
    rc = cli_main(["--state", str(db), "reset-cursor", "--source", "sqlite:psk.spots", "--dest",
                   "pskreporter", "--table", "psk.spots"])
    assert rc == 2
    err = capsys.readouterr().err
    assert "sqlite:psk.spots@psk-recorder" in err
    assert "sqlite:psk.spots@meteor-scatter" in err
    s = SqliteWatermarkStore(db)
    assert len(s.all_cursors()) == 1   # nothing was removed
    s.close()


# --- spec 4.4, test 14: last_send at the top level ---------------------------

V376_PIPELINE_KEYS = {
    "name", "client", "refused_reason", "deliverable_count",
    "dead_letter_count", "dead_letter_recent_count", "dead_letter_newest",
}

# Added after v3.76.  Consumers read keys by name, so an ADDED key is
# compatible and a REMOVED or RENAMED one is not — that asymmetry is what
# this pin exists to hold, so the baseline above is never edited and new
# keys are listed here instead.
ADDED_PIPELINE_KEYS = {
    # distinct datasets behind the dead letters, not the attempt count
    "dead_letter_datasets", "dead_letter_recent_datasets",
    # absent unless the store can say whether sends arrived
    "arrival",
}


def _seed_last_send(db):
    s = SqliteWatermarkStore(db)
    s.record_pipeline_states([("grape", "grape", "")])
    s.record_attempt(ts="2026-10-20T01:02:03+00:00", source_id="a",
                     dest_id="b", table="t", outcome="acked", records=7,
                     bytes_=1, error=None, pipeline="grape", client="grape")
    s.close()


def test_last_send_is_top_level_and_pipeline_keys_are_unchanged(tmp_path):
    db = tmp_path / "wm.db"
    _seed_last_send(db)
    out = summarize(db)
    assert out["last_send"] == [{
        "client": "grape", "pipeline": "grape", "outcome": "acked",
        "ts": "2026-10-20T01:02:03+00:00", "records": 7}]
    assert out["pipelines"]
    for p in out["pipelines"]:
        keys = set(p)
        # nothing the v3.76 contract promised may disappear
        assert V376_PIPELINE_KEYS <= keys, V376_PIPELINE_KEYS - keys
        # and nothing may appear that this file does not know about
        assert keys <= V376_PIPELINE_KEYS | ADDED_PIPELINE_KEYS, (
            keys - V376_PIPELINE_KEYS - ADDED_PIPELINE_KEYS)


def test_last_send_reads_empty_on_a_version_2_store(tmp_path):
    db = tmp_path / "wm.db"
    s = SqliteWatermarkStore(db)
    s._conn.execute("PRAGMA user_version = 2")
    s.close()
    s = SqliteWatermarkStore(db)
    assert s._v3 is False
    s.record_attempt(ts="2026-10-20T01:02:03+00:00", source_id="a",
                     dest_id="b", table="t", outcome="acked", records=7,
                     bytes_=1, error=None, pipeline="grape", client="grape")
    s.close()
    out = summarize(db)
    assert out["readable"] is True and out["last_send"] == []


def test_last_send_reads_empty_when_the_table_is_absent(tmp_path):
    db = tmp_path / "wm.db"
    s = SqliteWatermarkStore(db)
    s._conn.execute("DROP TABLE last_send")
    s._conn.commit()
    s.close()
    assert summarize(db)["last_send"] == []


# ---- arrival: did the files reach the destination? ----

def _arrival_store(db, pipelines=("psws",)):
    s = SqliteWatermarkStore(db)
    s.record_pipeline_states([(n, n, "") for n in pipelines])
    return s


def _deliver(s, dataset, sent_at, verdict, pipeline="psws"):
    s.record_delivery(pipeline=pipeline, dataset=dataset, dest_id="d",
                      files=[("f", 1)], sent_at=sent_at, verdict=verdict)


def _arr_pipe(out, name):
    return next(p for p in out["pipelines"] if p["name"] == name)


NOW = datetime(2026, 12, 8, tzinfo=timezone.utc)


def test_arrival_listing_confirmed_through(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    _deliver(s, "d1", "2026-12-01T00:00:00Z", "arrived")
    _deliver(s, "d2", "2026-12-02T00:00:00Z", "arrived")
    # sent verdict arrived, but the later check says missing: not confirmed
    _deliver(s, "d3", "2026-12-03T00:00:00Z", "arrived")
    s.record_check(pipeline="psws", dataset="d3",
                   checked_at="2026-12-04T00:00:00Z", check_verdict="missing")
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    assert arr["kind"] == "listing"
    assert arr["confirmed_through"] == "d2"
    assert arr["unconfirmed"] == ["d3"]


def test_arrival_confirmed_through_is_none_without_arrivals(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    _deliver(s, "d1", "2026-12-01T00:00:00Z", "missing")
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    # A send-time missing was never handed off: retries and dead letters
    # report it, not "unconfirmed".
    assert arr == {"kind": "listing", "confirmed_through": None,
                   "unconfirmed": [], "unconfirmed_count": 0}


def test_arrival_unconfirmed_means_lost_after_handoff(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    # handed off (arrived at send), lost later: unconfirmed
    _deliver(s, "late", "2026-12-03T00:00:00Z", "arrived")
    s.record_check(pipeline="psws", dataset="late",
                   checked_at="2026-12-05T00:00:00Z", check_verdict="short")
    _deliver(s, "early", "2026-12-02T00:00:00Z", "arrived")
    s.record_check(pipeline="psws", dataset="early",
                   checked_at="2026-12-05T00:00:00Z", check_verdict="missing")
    # never handed off: missing or short at send, whatever a check said
    _deliver(s, "never", "2026-12-04T00:00:00Z", "short")
    _deliver(s, "never2", "2026-12-04T00:00:00Z", "missing")
    s.record_check(pipeline="psws", dataset="never2",
                   checked_at="2026-12-05T00:00:00Z", check_verdict="missing")
    # arrived and never checked: not unconfirmed
    _deliver(s, "ok", "2026-12-02T00:00:00Z", "arrived")
    # missing at send, arrived at check: confirmed, not unconfirmed
    _deliver(s, "healed", "2026-12-04T00:00:00Z", "missing")
    s.record_check(pipeline="psws", dataset="healed",
                   checked_at="2026-12-05T00:00:00Z", check_verdict="arrived")
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    assert arr["unconfirmed"] == ["early", "late"]
    assert arr["confirmed_through"] == "ok"  # greatest NAME among arrived


def test_arrival_unconfirmed_only_inside_the_reconcile_window(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    for name, sent in (("old", "2026-11-30T00:00:00Z"),
                       ("new", "2026-12-02T00:00:00Z")):
        _deliver(s, name, sent, "arrived")
        s.record_check(pipeline="psws", dataset=name,
                       checked_at="2026-12-05T00:00:00Z",
                       check_verdict="missing")
    s.close()
    # now = 12-08: the window opens 12-01; "old" fell out of it
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    assert arr["unconfirmed"] == ["new"]


def test_summarize_sent_then_missing_is_unconfirmed(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    for v in ("missing", "corrupt"):
        _deliver(s, "d-" + v, "2026-12-03T00:00:00Z", "sent")
        s.record_check(pipeline="psws", dataset="d-" + v,
                       checked_at="2026-12-05T00:00:00Z", check_verdict=v)
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    # verdict "sent" marks a receipt-backed (wsprdaemon) pipeline
    assert arr["kind"] == "receipt"
    assert arr["unconfirmed"] == ["d-corrupt", "d-missing"]
    assert arr["confirmed_through"] is None


def test_summarize_sent_then_arrived_confirms_through(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    _deliver(s, "2026-12-02", "2026-12-03T00:00:00Z", "sent")
    s.record_check(pipeline="psws", dataset="2026-12-02",
                   checked_at="2026-12-05T00:00:00Z", check_verdict="arrived")
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    assert arr == {"kind": "receipt", "confirmed_through": "2026-12-02",
                   "unconfirmed": [], "unconfirmed_count": 0}


def test_summarize_unchecked_sent_is_not_lost(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    _deliver(s, "d1", "2026-12-03T00:00:00Z", "sent")
    _deliver(s, "d2", "2026-12-03T00:00:00Z", "sent")
    s.record_check(pipeline="psws", dataset="d2",
                   checked_at="2026-12-05T00:00:00Z", check_verdict="unknown")
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    assert arr["unconfirmed"] == []


def test_confirmed_through_is_the_greatest_dataset_name(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    _deliver(s, "OBS2026-12-05T00-00", "2026-12-06T00:10:00Z", "arrived")
    # a late retry of an older day lands after the newer one
    _deliver(s, "OBS2026-12-01T00-00", "2026-12-07T09:00:00Z", "arrived")
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    assert arr["confirmed_through"] == "OBS2026-12-05T00-00"


def test_arrival_none_for_tar_pipelines(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db, ("wspr", "mag"))
    s.record_attempt(ts="2026-12-01T00:00:00Z", source_id="a", dest_id="b",
                     table="t", outcome="acked", records=1, bytes_=1,
                     error=None, pipeline="wspr", client="wspr",
                     artifact="x.tar.gz", sha256="ab" * 32)
    s.record_attempt(ts="2026-12-01T00:00:00Z", source_id="a", dest_id="b",
                     table="t", outcome="acked", records=1, bytes_=1,
                     error=None, pipeline="mag", client="mag")
    s.close()
    out = summarize(db)
    assert _arr_pipe(out, "wspr")["arrival"] == {"kind": "none"}
    assert "arrival" not in _arr_pipe(out, "mag")


def test_arrival_listing_wins_over_sha256(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    _deliver(s, "d1", "2026-12-01T00:00:00Z", "arrived")
    s.record_attempt(ts="2026-12-01T00:00:00Z", source_id="a", dest_id="b",
                     table="t", outcome="acked", records=1, bytes_=1,
                     error=None, pipeline="psws", client="psws",
                     sha256="cd" * 32)
    s.close()
    assert _arr_pipe(summarize(db), "psws")["arrival"]["kind"] == "listing"


def test_arrival_does_not_invent_pipelines(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db, ("psws",))
    _deliver(s, "d1", "2026-12-01T00:00:00Z", "arrived", pipeline="ghost")
    s.record_attempt(ts="2026-12-01T00:00:00Z", source_id="a", dest_id="b",
                     table="t", outcome="acked", records=1, bytes_=1,
                     error=None, pipeline="ghost2", client="g",
                     sha256="ef" * 32)
    s.close()
    out = summarize(db)
    assert [p["name"] for p in out["pipelines"]] == ["psws"]
    assert "arrival" not in out["pipelines"][0]


def test_arrival_absent_on_v3_store(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    s._conn.execute("DROP TABLE deliveries")
    s._conn.execute("ALTER TABLE attempts DROP COLUMN sha256")
    s._conn.commit()
    s.close()
    out = summarize(db)
    assert out["readable"] is True
    assert out["pipelines"]
    assert all("arrival" not in p for p in out["pipelines"])


# ---- final review: receipt kind (H1/H2), bounded reads (H3) ----

def test_receipt_pipeline_never_checked_reads_none(tmp_path):
    # Until the gateways publish receipts no check is ever recorded
    # (unknown is not recorded): the arrival is not checkable yet.
    db = tmp_path / "wm.db"
    s = _arrival_store(db, ("wd",))
    _deliver(s, "AC0G_B1_261203_1200.tbz", "2026-12-03T12:00:00Z", "sent",
             pipeline="wd")
    _deliver(s, "AC0G_B1_261203_1202.tbz", "2026-12-03T12:02:00Z", "sent",
             pipeline="wd")
    s.close()
    assert _arr_pipe(summarize(db, now=NOW), "wd")["arrival"] == {"kind": "none"}


def test_receipt_pipeline_once_checked_reads_receipt(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db, ("wd", "psws"))
    a, b = "AC0G_B1_261203_1200.tbz", "AC0G_B1_261203_1202.tbz"
    _deliver(s, a, "2026-12-03T12:00:00Z", "sent", pipeline="wd")
    _deliver(s, b, "2026-12-03T12:02:00Z", "sent", pipeline="wd")
    s.record_check(pipeline="wd", dataset=a,
                   checked_at="2026-12-05T00:00:00Z", check_verdict="arrived")
    s.record_check(pipeline="wd", dataset=b,
                   checked_at="2026-12-05T00:00:00Z", check_verdict="missing")
    _deliver(s, "d1", "2026-12-03T00:00:00Z", "arrived")
    s.close()
    out = summarize(db, now=NOW)
    assert _arr_pipe(out, "wd")["arrival"] == {
        "kind": "receipt", "confirmed_through": a,
        "unconfirmed": [b], "unconfirmed_count": 1}
    assert _arr_pipe(out, "psws")["arrival"]["kind"] == "listing"


def test_unconfirmed_capped_at_20_newest_with_full_count(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    names = [f"d{i:02d}" for i in range(25)]
    for i, n in enumerate(names):
        _deliver(s, n, f"2026-12-03T00:{i:02d}:00Z", "arrived")
        s.record_check(pipeline="psws", dataset=n,
                       checked_at="2026-12-05T00:00:00Z",
                       check_verdict="missing")
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    assert arr["unconfirmed_count"] == 25
    assert arr["unconfirmed"] == names[5:]  # the newest 20, oldest first


def test_confirmed_through_reaches_rows_outside_the_window(tmp_path):
    # The window bounds what summarize reads row by row; confirmed_through
    # still names the greatest arrived dataset of every row kept.
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    _deliver(s, "OBS2026-11-01", "2026-11-02T00:00:00Z", "arrived")
    _deliver(s, "OBS2026-11-02", "2026-11-03T00:00:00Z", "missing")
    s.record_check(pipeline="psws", dataset="OBS2026-11-02",
                   checked_at="2026-11-04T00:00:00Z", check_verdict="arrived")
    _deliver(s, "OBS2026-12-01", "2026-12-02T00:00:00Z", "arrived")
    s.record_check(pipeline="psws", dataset="OBS2026-12-01",
                   checked_at="2026-12-04T00:00:00Z", check_verdict="missing")
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    assert arr == {"kind": "listing", "confirmed_through": "OBS2026-11-02",
                   "unconfirmed": ["OBS2026-12-01"], "unconfirmed_count": 1}


def test_listing_kind_kept_when_every_row_lies_outside_the_window(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    _deliver(s, "d1", "2026-10-01T00:00:00Z", "missing")
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    assert arr == {"kind": "listing", "confirmed_through": None,
                   "unconfirmed": [], "unconfirmed_count": 0}


def test_unreadable_sent_at_still_counts_as_recent(tmp_path):
    db = tmp_path / "wm.db"
    s = _arrival_store(db)
    _deliver(s, "d1", "garbage", "arrived")
    s.record_check(pipeline="psws", dataset="d1",
                   checked_at="2026-12-05T00:00:00Z", check_verdict="missing")
    s.close()
    arr = _arr_pipe(summarize(db, now=NOW), "psws")["arrival"]
    assert arr["unconfirmed"] == ["d1"]
