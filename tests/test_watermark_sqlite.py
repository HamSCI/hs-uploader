"""SqliteWatermarkStore — cursors, deliverables, dead-letter, attempts."""

from __future__ import annotations

from hs_uploader.watermark import Deliverable, SqliteWatermarkStore, schema


def _lexical(new: bytes, stored: bytes) -> bool:
    return new > stored


def test_cursor_round_trip(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    assert store.get_cursor("ch:wspr.spots", "wsprnet", "wspr.spots") == b""

    store.advance_cursor(
        "ch:wspr.spots", "wsprnet", "wspr.spots",
        cursor=b'{"time":"2026-05-08","tiebreak":"42"}',
        last_ack="2026-05-08T12:00:00+00:00", is_after=_lexical,
    )
    got = store.get_cursor("ch:wspr.spots", "wsprnet", "wspr.spots")
    assert got == b'{"time":"2026-05-08","tiebreak":"42"}'


def test_cursor_advance_is_upsert(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    for ts, n in [("2026-05-08", "1"), ("2026-05-09", "2"), ("2026-05-10", "3")]:
        store.advance_cursor(
            "src", "dest", "tbl",
            cursor=ts.encode(), last_ack=ts, is_after=_lexical,
        )
    assert store.get_cursor("src", "dest", "tbl") == b"2026-05-10"


def test_cursors_are_per_destination(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    store.advance_cursor(
        "ch:wspr.spots", "wsprdaemon", "wspr.spots",
        cursor=b"A", last_ack="t1", is_after=_lexical,
    )
    store.advance_cursor(
        "ch:wspr.spots", "wsprnet", "wspr.spots",
        cursor=b"B", last_ack="t2", is_after=_lexical,
    )
    assert store.get_cursor("ch:wspr.spots", "wsprdaemon", "wspr.spots") == b"A"
    assert store.get_cursor("ch:wspr.spots", "wsprnet", "wspr.spots") == b"B"


def test_reset_cursor(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    store.advance_cursor("s", "d", "t", cursor=b"X", last_ack="t1",
                         is_after=_lexical)
    assert store.reset_cursor("s", "d", "t") is True
    assert store.get_cursor("s", "d", "t") == b""
    # Second reset is a no-op return.
    assert store.reset_cursor("s", "d", "t") is False


def test_record_attempt_and_recent(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    for i in range(5):
        store.record_attempt(
            ts=f"2026-05-08T12:00:0{i}+00:00",
            source_id="s", dest_id="d", table="t",
            outcome="acked", records=10, bytes_=200, error=None,
        )
    rows = store.recent_attempts(limit=3)
    assert len(rows) == 3
    # Most-recent first.
    assert rows[0]["ts"] == "2026-05-08T12:00:04+00:00"


def test_deliverable_pop_due_returns_only_due(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    store.enqueue_deliverable(
        pipeline="p", payload_blob=b"old",
        enqueued_at="2026-05-08T11:00:00+00:00",
        next_attempt_at="2026-05-08T11:00:30+00:00",
    )
    store.enqueue_deliverable(
        pipeline="p", payload_blob=b"future",
        enqueued_at="2026-05-08T11:00:00+00:00",
        next_attempt_at="2026-05-08T13:00:00+00:00",
    )
    # Now=12:00 — only the first is due.
    d = store.pop_due_deliverable("p", now="2026-05-08T12:00:00+00:00")
    assert d is not None
    assert d.payload_blob == b"old"
    assert d.attempts == 0
    # The future one is still queued; another pop returns None.
    d2 = store.pop_due_deliverable("p", now="2026-05-08T12:00:00+00:00")
    assert d2 is None
    assert store.deliverable_count("p") == 1


def test_requeue_deliverable_preserves_id(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    did = store.enqueue_deliverable(
        pipeline="p", payload_blob=b"x",
        enqueued_at="2026-05-08T11:00:00+00:00",
        next_attempt_at="2026-05-08T11:00:30+00:00",
    )
    d = store.pop_due_deliverable("p", now="2026-05-08T12:00:00+00:00")
    assert d is not None and d.id == did
    # Requeue with bumped attempts and a fresh next-attempt time.
    store.requeue_deliverable(
        Deliverable(
            id=d.id,
            pipeline=d.pipeline,
            payload_blob=d.payload_blob,
            enqueued_at=d.enqueued_at,
            attempts=1,
            next_attempt_at="2026-05-08T11:01:00+00:00",
        )
    )
    d2 = store.pop_due_deliverable("p", now="2026-05-08T12:00:00+00:00")
    assert d2 is not None
    assert d2.id == did
    assert d2.attempts == 1


def test_dead_letter_count(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    assert store.dead_letter_count() == 0
    store.send_to_dead_letter(
        ts="2026-05-08T12:00:00+00:00",
        pipeline="p", payload_blob=b"oops",
        final_error="server returned 500",
    )
    assert store.dead_letter_count() == 1


def test_attempts_ring_buffer_trims(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    # Force the ring size down for the test.
    from hs_uploader.watermark import sqlite as sqlite_mod
    original = sqlite_mod._ATTEMPTS_RING_SIZE
    sqlite_mod._ATTEMPTS_RING_SIZE = 3
    try:
        for i in range(5):
            store.record_attempt(
                ts=f"t{i}", source_id="s", dest_id="d", table="t",
                outcome="acked", records=1, bytes_=None, error=None,
            )
        rows = store.recent_attempts(limit=10)
        assert len(rows) == 3
        # Newest survive.
        assert {r["ts"] for r in rows} == {"t4", "t3", "t2"}
    finally:
        sqlite_mod._ATTEMPTS_RING_SIZE = original


# ---- group-writable post-init -----------------------------------------


def test_group_writable_after_construct(tmp_path):
    """Watermark db + WAL/SHM sidecars are group-writable after the
    constructor returns.  Without this, the second HamSCI client to
    open the db (different system user, same supplementary group)
    gets "attempt to write a readonly database" — observed on bee1
    2026-05-12 during the wspr-uploader cutover."""
    import stat
    db_path = tmp_path / "w.db"
    SqliteWatermarkStore(db_path)
    mode = (db_path).stat().st_mode
    assert mode & stat.S_IWGRP, (
        f"main db mode {oct(mode & 0o7777)} missing group-write bit"
    )


def test_chmod_failure_is_silent(tmp_path):
    """Non-owner callers can't chmod — the constructor must not crash.
    Best-effort visibility, not control flow."""
    from unittest.mock import patch
    with patch("os.chmod", side_effect=PermissionError("not owner")):
        # No raise — the watermark store construct succeeds even if
        # chmod is unauthorized.
        SqliteWatermarkStore(tmp_path / "w.db")


def test_memory_db_no_chmod(tmp_path):
    """``:memory:`` paths have no on-disk file; chmod must skip cleanly."""
    # Just verify no exception.
    SqliteWatermarkStore(":memory:")


def test_store_waits_for_a_busy_database(tmp_path):
    """The daemon, the recorders' in-process senders and `hs-uploader migrate`
    all write watermarks.db.  With sqlite3's default 5 s wait the store raised
    "database is locked" at daemon start (AC1SN, align 2026-11-16) and in the
    pump loop (N8UR, ~40 since 11-14).  It waits as long as migrate does."""
    from hs_uploader.watermark.schema import BUSY_TIMEOUT_S
    from hs_uploader.watermark.sqlite import SqliteWatermarkStore
    store = SqliteWatermarkStore(tmp_path / "watermarks.db")
    ms = store._conn.execute("PRAGMA busy_timeout").fetchone()[0]
    assert ms >= BUSY_TIMEOUT_S * 1000


# ---- schema 4: attempts name the artifact; deliveries ----------------------


def _attempt(store, **kw):
    store.record_attempt(ts="2026-12-01T00:00:00+00:00", source_id="s",
                         dest_id="d", table="t", outcome="acked", records=1,
                         bytes_=2, error=None, pipeline="p", client="c", **kw)


def _make_v3(store):
    conn = store._conn
    for col in ("artifact", "sha256", "server"):
        conn.execute(f"ALTER TABLE attempts DROP COLUMN {col}")
    conn.execute("DROP TABLE deliveries")
    conn.execute("PRAGMA user_version = 3")
    conn.commit()
    store.refresh_schema_version()


def test_record_delivery_upserts_and_round_trips(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    store.record_delivery(pipeline="p", dataset="2026-12-01", dest_id="psws",
                          files=[("/a/x.zip", 10)],
                          sent_at="2026-12-02T00:00:00+00:00", verdict="sent")
    store.record_check(pipeline="p", dataset="2026-12-01",
                       checked_at="2026-12-01T12:00:00+00:00",
                       check_verdict="present")
    store.record_delivery(pipeline="p", dataset="2026-12-01", dest_id="psws",
                          files=[("/a/y.zip", 20), ("/a/z.zip", 30)],
                          sent_at="2026-12-02T01:00:00+00:00", verdict="sent",
                          detail="again")
    rows = store.deliveries("p", "2026-12-01T00:00:00+00:00")
    assert len(rows) == 1
    d = rows[0]
    assert d.files == [("/a/y.zip", 20), ("/a/z.zip", 30)]
    assert (d.pipeline, d.dataset, d.dest_id, d.detail) == (
        "p", "2026-12-01", "psws", "again")
    assert d.checked_at == "" and d.check_verdict == ""   # resend cleared it
    store.record_check(pipeline="p", dataset="2026-12-01",
                       checked_at="2026-12-03T00:00:00+00:00",
                       check_verdict="present")
    d = store.deliveries("p", "")[0]
    assert (d.checked_at, d.check_verdict) == (
        "2026-12-03T00:00:00+00:00", "present")
    assert d.detail == "again"                            # empty detail kept
    assert store.deliveries("p", "2026-12-02T02:00:00+00:00") == []
    assert store.deliveries("other", "") == []


def test_record_attempt_writes_sha256_at_v4(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    _attempt(store, artifact="a.tbz", sha256="ab" * 32, server="gw1")
    row = store.recent_attempts(1)[0]
    assert (row["artifact"], row["sha256"], row["server"]) == (
        "a.tbz", "ab" * 32, "gw1")


def test_v3_store_skips_new_writes(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    _make_v3(store)
    assert not store.supports_deliveries
    store._conn.execute(schema._V4_DELIVERIES_DDL)
    store._conn.commit()
    store.record_delivery(pipeline="p", dataset="d", dest_id="x",
                          files=[("/f", 1)], sent_at="t", verdict="sent")
    store.record_check(pipeline="p", dataset="d", checked_at="t",
                       check_verdict="present")
    assert store._conn.execute(
        "SELECT count(*) FROM deliveries").fetchone()[0] == 0
    _attempt(store, sha256="ab" * 32)
    row = store.recent_attempts(1)[0]
    assert row["pipeline"] == "p" and row["client"] == "c"
    assert "sha256" not in row.keys()


def test_prune_deliveries_deletes_rows_sent_before_cutoff(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    for ds, at in (("old", "2026-11-01T00:00:00Z"),
                   ("edge", "2026-11-18T00:00:00Z"),
                   ("new", "2026-12-17T00:00:00Z")):
        store.record_delivery(pipeline="p", dataset=ds, dest_id="gw1",
                              files=[("/f", 1)], sent_at=at, verdict="sent")
    assert store.prune_deliveries("2026-11-18T00:00:00Z") == 1
    assert [d.dataset for d in store.deliveries("p", "")] == ["edge", "new"]
    assert store.prune_deliveries("2026-11-18T00:00:00Z") == 0


def test_prune_deliveries_below_v4_writes_nothing(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    _make_v3(store)
    assert store.prune_deliveries("2027-01-01T00:00:00Z") == 0


def test_record_check_with_sha_skips_a_resend_with_new_content(tmp_path):
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    store.record_delivery(pipeline="p", dataset="a.tbz", dest_id="gw1",
                          files=[("/a.tbz", 1)], sent_at="2026-12-17T00:00:00Z",
                          verdict="sent", sha256="aa" * 32)
    store.record_delivery(pipeline="p", dataset="a.tbz", dest_id="gw1",
                          files=[("/a.tbz", 2)], sent_at="2026-12-17T01:00:00Z",
                          verdict="sent", sha256="bb" * 32)
    store.record_check(pipeline="p", dataset="a.tbz", checked_at="t",
                       check_verdict="arrived", sha256="aa" * 32)
    d = store.deliveries("p", "")[0]
    assert (d.checked_at, d.check_verdict) == ("", "")
    store.record_check(pipeline="p", dataset="a.tbz", checked_at="t",
                       check_verdict="arrived", sha256="bb" * 32)
    assert store.deliveries("p", "")[0].check_verdict == "arrived"
