"""The psk rider gate in WsprCycleSource (spec-sink-2b-part2 §5, test 10).

wspr-recorder's `wspr-wsprdaemon` pipeline pulls each cycle's `psk.spots`
rows into the WSPR tar (`include_psk`).  While the carry-over marker stands,
a psk row rides only when its producer's effective state reads `upload` at
build time.  The producer comes from the row's `producer` column, or from
`infer_producer` when that reads `''` or the sink has no such column.  The
cycle's WSPR spots and noise stay exactly as they were.

The rule checks the state when the tar ships (Michael's answer 1): a row
stored while its producer read `fill` rides once the producer reads `upload`,
if its cycle has not shipped yet.  The cycle's send record advances when the
tar ships, so a rider left out then never rides later.

Every test that asserts an absence also shows, in the same harness, the
thing present under the one changed condition (Global Constraint 1).
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import types
from pathlib import Path

import pytest

import hs_uploader.sinkswitch as sinkswitch
import hs_uploader.sources.wspr_cycle as wspr_cycle
from hs_uploader import daemon
from hs_uploader import Pipeline, StationIdentity, Uploader
from hs_uploader.pipeline_factory import build_entry
from hs_uploader.pipelines_d import sinks_dir_for
from hs_uploader.sink import PENDING_UPLOADS_DDL, SqliteConfig, Writer
from hs_uploader.sources.wspr_cycle import WsprCycleSource
from hs_uploader.watermark.sqlite import SqliteWatermarkStore

from conftest import MemoryTransport

LOGGER = "hs_uploader.sources.wspr_cycle"
C1 = "2026-01-05T00:00:00Z"
C2 = "2026-01-05T00:02:00Z"
BEFORE = b"2026-01-01T00:00:00Z"   # a stored send record before every cycle

# A sink as v3.69 and older made it: no `producer`, no `local` column.
_OLD_DDL = """
CREATE TABLE pending_uploads (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    target_db       TEXT NOT NULL,
    target_table    TEXT NOT NULL,
    schema_version  INTEGER NOT NULL DEFAULT 0,
    payload_json    TEXT NOT NULL,
    queued_at       TEXT NOT NULL
)
"""


# ---- harness ---------------------------------------------------------------


@pytest.fixture
def tree(tmp_path):
    """A scratch sinks/, a standing marker, and an empty sink."""
    sinks = tmp_path / "sinks"
    sinks.mkdir()
    marker = tmp_path / "state" / sinkswitch.MARKER_NAME
    marker.parent.mkdir()
    marker.write_text("carry-over done\n")
    db = tmp_path / "sink.db"
    with sqlite3.connect(db) as c:
        c.executescript(PENDING_UPLOADS_DDL)
    return types.SimpleNamespace(sinks=sinks, marker=marker, db=db,
                                 tmp=tmp_path)


def _switch(sinks, name, state):
    """Write sinks/<name>.toml with a new inode, so read_switch's cache misses."""
    path = sinks / f"{name}.toml"
    tmp = sinks / f".{name}.tmp"
    tmp.write_text(f'client = "{name}"\nstate = "{state}"\n')
    os.replace(tmp, path)


def _add(db, target_db, table, payload, *, producer=None):
    """Insert one row; `producer=None` leaves a sink without the column alone."""
    with sqlite3.connect(db) as c:
        if producer is None:
            c.execute(
                "INSERT INTO pending_uploads (target_db, target_table, "
                "schema_version, payload_json, queued_at) "
                "VALUES (?,?,2,?,'2026-01-05T00:00:30Z')",
                (target_db, table, json.dumps(payload)))
        else:
            c.execute(
                "INSERT INTO pending_uploads (target_db, target_table, "
                "schema_version, payload_json, queued_at, producer) "
                "VALUES (?,?,2,?,'2026-01-05T00:00:30Z',?)",
                (target_db, table, json.dumps(payload), producer))


def _cycle(db, cycle=C1, *, ft8="psk-recorder", msk="meteor-scatter",
           wspr="wspr-recorder"):
    """One cycle: 2 WSPR spots, 1 noise, 2 FT8 and 2 MSK144 psk rows."""
    _add(db, "wspr", "spots", {"time": cycle, "k": "s1", "snr": -21}, producer=wspr)
    _add(db, "psk", "spots", {"time": cycle, "k": "ft8-a", "mode": "FT8"}, producer=ft8)
    _add(db, "wspr", "noise", {"time": cycle, "k": "n1", "rms": -130.5}, producer=wspr)
    _add(db, "psk", "spots", {"time": cycle, "k": "msk-a", "mode": "MSK144"}, producer=msk)
    _add(db, "wspr", "spots", {"time": cycle, "k": "s2", "snr": -5}, producer=wspr)
    _add(db, "psk", "spots", {"time": cycle, "k": "ft8-b", "mode": "FT8"}, producer=ft8)
    _add(db, "psk", "spots", {"time": cycle, "k": "msk-b", "mode": "msk144"}, producer=msk)


def _src(t, **kw):
    return WsprCycleSource(db_path=t.db, include_psk=True, sinks_dir=t.sinks,
                           marker=t.marker, **kw)


def _batches(src, cursor=BEFORE):
    return list(src.iter_batches(cursor, 1000))


def _keys(batch, table=None):
    return [r.columns["k"] for r in batch.records
            if table is None or r.table == table]


def _psk(src, cursor=BEFORE):
    return [k for b in _batches(src, cursor) for k in _keys(b, "psk.spots")]


def _wspr_bytes(batch):
    """The batch's WSPR records, as bytes, in order."""
    return [json.dumps([r.table, r.time.isoformat(), r.columns], sort_keys=True)
            for r in batch.records if r.table.startswith("wspr.")]


def _rider_lines(caplog):
    return [r for r in caplog.records
            if r.name == LOGGER and "wsprdaemon tar" in r.getMessage()]


# ---- the rule ---------------------------------------------------------------


def test_fill_rows_stay_out_upload_rows_ride_and_wspr_rows_are_untouched(tree):
    _cycle(tree.db)
    _switch(tree.sinks, "psk-recorder", "fill")
    _switch(tree.sinks, "meteor-scatter", "upload")
    (got,) = _batches(_src(tree))
    assert _keys(got, "psk.spots") == ["msk-a", "msk-b"]
    # The unfiltered batch: the same source with no marker standing.
    (bare,) = _batches(WsprCycleSource(
        db_path=tree.db, include_psk=True, sinks_dir=tree.sinks,
        marker=tree.tmp / "absent"))
    assert _keys(bare, "psk.spots") == ["ft8-a", "msk-a", "ft8-b", "msk-b"]
    assert _wspr_bytes(got) == _wspr_bytes(bare)
    assert _keys(got, "wspr.spots") == ["s1", "s2"]
    assert _keys(got, "wspr.noise") == ["n1"]
    assert got.cursor_after == bare.cursor_after == C1.encode()
    assert got.commit_token == bare.commit_token


@pytest.mark.parametrize("client,site,rides", [
    ("upload", None, True),
    ("upload", "upload", True),
    ("fill", None, False),
    ("off", None, False),
    ("upload", "fill", False),        # the stricter of the two
    ("upload", "off", False),
    ("missing", None, False),         # no client file: fails closed (§5: only upload)
    ("broken", None, False),          # a broken file reads off
    ("upload", "broken", False),
])
def test_a_row_rides_only_while_its_producer_reads_upload(tree, client, site, rides):
    _cycle(tree.db)
    _switch(tree.sinks, "meteor-scatter", "upload")
    if client == "broken":
        (tree.sinks / "psk-recorder.toml").write_text("state = [\n")
    elif client != "missing":
        _switch(tree.sinks, "psk-recorder", client)
    if site == "broken":
        (tree.sinks / "site.toml").write_text("state = \"sideways\"\n")
    elif site is not None:
        _switch(tree.sinks, "site", site)
    ft8 = [k for k in _psk(_src(tree)) if k.startswith("ft8")]
    assert ft8 == (["ft8-a", "ft8-b"] if rides else [])


def test_rows_stored_with_no_producer_are_judged_by_inference(tree):
    _cycle(tree.db, ft8="", msk="")
    _switch(tree.sinks, "psk-recorder", "fill")
    _switch(tree.sinks, "meteor-scatter", "upload")
    src = _src(tree)
    assert _psk(src) == ["msk-a", "msk-b"]
    # Control: the inferred producer, not the empty name, decides.
    _switch(tree.sinks, "psk-recorder", "upload")
    _switch(tree.sinks, "meteor-scatter", "fill")
    assert _psk(src) == ["ft8-a", "ft8-b"]


def test_a_named_producer_wins_over_inference(tree):
    # An FT8 row a client named meteor-scatter is judged as meteor-scatter.
    _cycle(tree.db, ft8="meteor-scatter")
    _switch(tree.sinks, "psk-recorder", "upload")
    _switch(tree.sinks, "meteor-scatter", "fill")
    assert _psk(_src(tree)) == []
    _switch(tree.sinks, "meteor-scatter", "upload")
    assert _psk(_src(tree)) == ["ft8-a", "msk-a", "ft8-b", "msk-b"]


def test_no_marker_keeps_every_row_and_the_marker_counts_live(tree):
    _cycle(tree.db)
    _switch(tree.sinks, "psk-recorder", "fill")
    _switch(tree.sinks, "meteor-scatter", "upload")
    tree.marker.unlink()
    src = _src(tree)
    assert _psk(src) == ["ft8-a", "msk-a", "ft8-b", "msk-b"]
    # Positive control: the marker appears, the same source drops FT8.
    tree.marker.write_text("carry-over done\n")
    assert _psk(src) == ["msk-a", "msk-b"]
    # And it goes again: every row rides again.
    tree.marker.unlink()
    assert _psk(src) == ["ft8-a", "msk-a", "ft8-b", "msk-b"]


def test_a_sink_without_the_producer_column_filters_by_inference(tmp_path, tree):
    old = tmp_path / "old.db"
    with sqlite3.connect(old) as c:
        c.executescript(_OLD_DDL)
    _cycle(old, ft8=None, msk=None, wspr=None)
    _switch(tree.sinks, "psk-recorder", "fill")
    _switch(tree.sinks, "meteor-scatter", "upload")
    src = WsprCycleSource(db_path=old, include_psk=True, sinks_dir=tree.sinks,
                          marker=tree.marker)
    (got,) = _batches(src)
    assert _keys(got, "psk.spots") == ["msk-a", "msk-b"]
    assert _keys(got, "wspr.spots") == ["s1", "s2"]
    _switch(tree.sinks, "psk-recorder", "upload")
    assert _psk(src) == ["ft8-a", "msk-a", "ft8-b", "msk-b"]


def test_the_shim_built_source_filters_with_the_default_paths(tree, monkeypatch):
    # wspr-recorder/wspr_recorder/hs_uploader_shim.py:739-746 at b523524:
    #     WsprCycleSource(db_path=self._sink_db,
    #                     expected_reporters=self._merge_reporters,
    #                     backstop_sec=self._merge_backstop_sec,
    #                     include_psk=True)
    # It passes neither sinks_dir nor marker.  Point the defaults at scratch.
    monkeypatch.setattr(sinkswitch, "DEFAULT_SINKS_DIR", tree.sinks)
    monkeypatch.setenv("HS_UPLOADER_STATE_DIR", str(tree.marker.parent))
    _cycle(tree.db)
    _switch(tree.sinks, "psk-recorder", "fill")
    _switch(tree.sinks, "meteor-scatter", "upload")
    src = WsprCycleSource(db_path=tree.db, expected_reporters=set(),
                          backstop_sec=90.0, include_psk=True)
    assert _psk(src) == ["msk-a", "msk-b"]
    # Control: the same source, the producer at upload, rides.
    _switch(tree.sinks, "psk-recorder", "upload")
    assert _psk(src) == ["ft8-a", "msk-a", "ft8-b", "msk-b"]


def test_without_include_psk_no_rider_is_read(tree):
    _cycle(tree.db)
    _switch(tree.sinks, "psk-recorder", "upload")
    _switch(tree.sinks, "meteor-scatter", "upload")
    src = WsprCycleSource(db_path=tree.db, sinks_dir=tree.sinks, marker=tree.marker)
    (got,) = _batches(src)
    assert _keys(got) == ["s1", "n1", "s2"]


# ---- the log ----------------------------------------------------------------


def test_a_hundred_cycles_log_one_line_per_producer_decision(tree, caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    cycles = [f"2026-01-05T{(i * 2) // 60:02d}:{(i * 2) % 60:02d}:00Z"
              for i in range(100)]
    for c in cycles:
        _cycle(tree.db, c)
    _switch(tree.sinks, "psk-recorder", "fill")
    _switch(tree.sinks, "meteor-scatter", "upload")
    src = _src(tree)
    got = _batches(src)
    assert len(got) == 100 and all(_keys(b, "psk.spots") == ["msk-a", "msk-b"]
                                   for b in got)
    lines = _rider_lines(caplog)
    assert len(lines) == 1
    assert "psk-recorder" in lines[0].getMessage()
    assert "fill" in lines[0].getMessage()
    assert lines[0].levelno == logging.INFO
    # The per-cycle line counts what it left out.
    ready = [r.getMessage() for r in caplog.records
             if r.name == LOGGER and " ready (" in r.getMessage()]
    assert len(ready) == 100
    assert all(m.endswith("2 psk, 2 psk left out)") for m in ready)

    # Positive control: the decision changes, one more line, then silence.
    caplog.clear()
    _switch(tree.sinks, "psk-recorder", "upload")
    again = _batches(src)
    assert all(_keys(b, "psk.spots") == ["ft8-a", "msk-a", "ft8-b", "msk-b"]
               for b in again)
    lines = _rider_lines(caplog)
    assert len(lines) == 1 and "psk-recorder" in lines[0].getMessage()
    assert "again" in lines[0].getMessage()


def test_a_failing_check_leaves_the_riders_out_and_logs_once(tree, monkeypatch,
                                                             caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    for i in range(100):
        _cycle(tree.db, f"2026-01-05T{(i * 2) // 60:02d}:{(i * 2) % 60:02d}:00Z")
    _switch(tree.sinks, "psk-recorder", "upload")
    _switch(tree.sinks, "meteor-scatter", "upload")

    def boom(*_a, **_k):
        raise RuntimeError("disk on fire, " + os.urandom(4).hex())

    monkeypatch.setattr(sinkswitch, "effective_state", boom)
    got = _batches(_src(tree))
    assert len(got) == 100
    assert all(_keys(b) == ["s1", "n1", "s2"] for b in got)   # WSPR still ships
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1 and "RuntimeError" in errors[0].getMessage()
    # Control: once the check works, the riders ride.
    monkeypatch.undo()
    assert _keys(_batches(_src(tree))[0], "psk.spots") == [
        "ft8-a", "msk-a", "ft8-b", "msk-b"]


# ---- ship time, and the send record ------------------------------------------


def test_a_row_stored_at_fill_rides_once_its_producer_reads_upload(tree):
    """Ship-time rule only (Michael's answer 1): what a producer held at
    `fill` rides out once it reads `upload`, while its cycle has not shipped."""
    _switch(tree.sinks, "psk-recorder", "fill")
    _switch(tree.sinks, "meteor-scatter", "upload")
    _switch(tree.sinks, "wspr-recorder", "upload")
    cfg = SqliteConfig(path=str(tree.db))
    psk = Writer("psk", "spots", config=cfg, sinks_dir=tree.sinks,
                 marker=tree.marker, producer="psk-recorder")
    wspr = Writer("wspr", "spots", config=cfg, sinks_dir=tree.sinks,
                  marker=tree.marker, producer="wspr-recorder")
    psk.insert([{"time": C1, "k": "ft8-a", "mode": "FT8"}])   # stored at fill
    wspr.insert([{"time": C1, "k": "s1"}])
    psk.flush()
    wspr.flush()
    src = _src(tree)
    assert _psk(src) == []                       # built now: left out
    _switch(tree.sinks, "psk-recorder", "upload")
    assert _psk(src) == ["ft8-a"]                # built after the raise: rides


def _pipe(src, store):
    t = MemoryTransport("wspr.spots", accepts_versions=(1, 2))
    t.ACCEPTS.update({"wspr.noise": [1, 2], "psk.spots": [1, 2]})
    return Pipeline(name="wspr-wsprdaemon", source=src, transport=t,
                    watermark=store,
                    identity=StationIdentity(call="AC0G", grid="EM38ww"),
                    client="wspr-recorder")


def test_a_rider_left_out_when_its_cycle_ships_never_rides_later(tree):
    """ENFORCEMENT GATE: the send record advances when the tar ships."""
    _cycle(tree.db, C1)
    _switch(tree.sinks, "psk-recorder", "fill")
    _switch(tree.sinks, "meteor-scatter", "upload")
    store = SqliteWatermarkStore(tree.tmp / "wm.db")
    p = _pipe(_src(tree, start_at="beginning"), store)
    up = Uploader([p])
    up.pump_until_idle()
    assert [_keys(b, "psk.spots") for b in p.transport.shipped] == [["msk-a", "msk-b"]]
    key = (p.source_id(), p.dest_id(), p.transport.primary_table())
    assert store.get_cursor(*key) == C1.encode()

    _switch(tree.sinks, "psk-recorder", "upload")
    _cycle(tree.db, C2)
    up.pump_until_idle()
    shipped = [b.cursor_after for b in p.transport.shipped]
    assert shipped == [C1.encode(), C2.encode()]      # C1 never ships twice
    assert _keys(p.transport.shipped[1], "psk.spots") == [
        "ft8-a", "msk-a", "ft8-b", "msk-b"]
    ft8_c1 = [r for b in p.transport.shipped for r in b.records
              if r.table == "psk.spots" and r.columns["time"] == C1
              and r.columns["mode"] == "FT8"]
    assert ft8_c1 == []

    # Control: the C1 FT8 rows still sit in the sink, and a send record
    # that has not passed C1 would carry them now.
    fresh = _pipe(_src(tree, start_at="beginning"),
                  SqliteWatermarkStore(tree.tmp / "wm2.db"))
    Uploader([fresh]).pump_until_idle()
    assert _keys(fresh.transport.shipped[0], "psk.spots") == [
        "ft8-a", "msk-a", "ft8-b", "msk-b"]


# ---- the daemon passes its paths -----------------------------------------------


_ENTRY = {
    "name": "wspr-wsprdaemon",
    "client": "wspr-recorder",
    "source": {"type": "wspr_cycle", "include_psk": True},
    "transport": {"type": "wsprdaemon_tar", "servers": ["gw1.example"],
                  "receiver": "AC0G"},
}


def test_build_entry_passes_the_paths_to_the_source(tree):
    store = SqliteWatermarkStore(tree.tmp / "wm.db")
    p = build_entry(_ENTRY, base_identity={}, watermark=store,
                    sinks_dir=tree.sinks, marker=tree.marker)
    assert p.source.sinks_dir == tree.sinks
    assert p.source.marker == tree.marker
    # Left out, the source reads the library's defaults at each cycle.
    q = build_entry(_ENTRY, base_identity={}, watermark=store)
    assert q.source.sinks_dir is None and q.source.marker is None


def test_the_daemon_gives_the_rider_its_own_sinks_dir_and_marker(tree, monkeypatch):
    monkeypatch.setenv("HS_UPLOADER_STATE_DIR", str(tree.tmp))
    etc = tree.tmp / "etc"
    etc.mkdir()
    manifest = etc / "pipelines.toml"
    manifest.write_text(
        '[identity]\ncall = "AC0G"\ngrid = "EM38ww"\n\n'
        "[[pipeline]]\n"
        'name = "wspr-wsprdaemon"\n'
        '[pipeline.source]\ntype = "wspr_cycle"\ninclude_psk = true\n'
        f'db_path = "{tree.db}"\n'
        '[pipeline.transport]\ntype = "wsprdaemon_tar"\n'
        'servers = ["gw1.example"]\nreceiver = "AC0G"\n')
    (etc / "pipelines.d").mkdir()
    (etc / "pipelines.d" / "wspr-recorder.toml").write_text(
        'client = "wspr-recorder"\n\n[[pipeline]]\n'
        'name = "wspr-cycle-2"\n'
        '[pipeline.source]\ntype = "wspr_cycle"\ninclude_psk = true\n'
        f'db_path = "{tree.db}"\nstart_at = "beginning"\n'
        '[pipeline.transport]\ntype = "wsprdaemon_tar"\n'
        'servers = ["gw2.example"]\nreceiver = "AC0G"\n')
    store = SqliteWatermarkStore(tree.tmp / "wm.db")
    r = daemon.Rebuilder(manifest, daemon.load_manifest(manifest), store,
                         marker=tree.marker)
    running, _built, refused = r.start()
    assert refused == []
    sources = {p.name: p.source for p in running}
    assert set(sources) == {"wspr-wsprdaemon", "wspr-cycle-2"}
    for s in sources.values():
        assert s.sinks_dir == sinks_dir_for(manifest) == etc / "sinks"
        assert s.marker == tree.marker


# ---- caps, the reminder, the warnings (Task 8 review M2, M3) ------------------


def _times(n):
    return [f"2026-01-05T{(i * 2) // 60:02d}:{(i * 2) % 60:02d}:00Z"
            for i in range(n)]


def test_tracked_producers_are_capped_at_64_with_one_warning(tree, caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    # 65 producers, none with a switch file: each reads off, each stays out.
    names = [f"p-{i:02d}" for i in range(65)]
    for c in _times(3):
        _add(tree.db, "wspr", "spots", {"time": c, "k": "s"}, producer="wspr-recorder")
        _add(tree.db, "wspr", "noise", {"time": c, "k": "n"}, producer="wspr-recorder")
        for n in names:
            _add(tree.db, "psk", "spots", {"time": c, "k": n, "mode": "FT8"},
                 producer=n)
    got = _batches(_src(tree))
    assert len(got) == 3 and all(_keys(b, "psk.spots") == [] for b in got)
    lines = _rider_lines(caplog)
    assert len(lines) == 64                       # one per tracked producer
    assert {n for n in names if any(n in r.getMessage() for r in lines)} \
        == set(names[:64])
    warnings = [r for r in caplog.records
                if r.name == LOGGER and r.levelno == logging.WARNING
                and "producers tracked" in r.getMessage()]
    assert len(warnings) == 1 and "64" in warnings[0].getMessage()


def test_exception_types_are_capped_at_64(tree, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    times = _times(66)
    for c in times:
        _add(tree.db, "wspr", "spots", {"time": c, "k": "s"}, producer="wspr-recorder")
        _add(tree.db, "wspr", "noise", {"time": c, "k": "n"}, producer="wspr-recorder")
        _add(tree.db, "psk", "spots", {"time": c, "k": "f", "mode": "FT8"},
             producer="psk-recorder")
    kinds = [type(f"Fault{i:02d}", (Exception,), {}) for i in range(66)]
    calls = iter(kinds)

    def boom(*_a, **_k):
        raise next(calls)("x")

    monkeypatch.setattr(sinkswitch, "effective_state", boom)
    got = _batches(_src(tree))
    assert len(got) == 66
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 64                      # the 65th and 66th stay silent
    assert all(f"Fault{i:02d}" in errors[i] for i in range(64))


def test_a_recurring_check_fault_reminds_every_six_hours(tree, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    _cycle(tree.db)
    now = [1000.0]
    monkeypatch.setattr(wspr_cycle, "_clock", lambda: now[0])

    def boom(*_a, **_k):
        raise RuntimeError("x")

    monkeypatch.setattr(sinkswitch, "effective_state", boom)
    src = _src(tree)

    def errors():
        return [r for r in caplog.records if r.levelno == logging.ERROR]

    _batches(src)
    assert len(errors()) == 1
    for dt in (60.0, 3600.0, 6 * 3600.0 - 1):
        now[0] = 1000.0 + dt
        _batches(src)
    assert len(errors()) == 1                     # silent inside 6 h
    now[0] = 1000.0 + 6 * 3600.0
    _batches(src)
    assert len(errors()) == 2                     # the reminder
    now[0] += 1.0
    _batches(src)
    assert len(errors()) == 2


@pytest.mark.parametrize("missing", ["noise", "spots"])
def test_the_one_table_warnings_count_the_riders_left_out(tree, caplog, missing):
    caplog.set_level(logging.INFO, logger=LOGGER)
    present = "spots" if missing == "noise" else "noise"
    _add(tree.db, "wspr", present, {"time": C1, "k": "w"}, producer="wspr-recorder")
    for k in ("ft8-a", "ft8-b", "ft8-c"):
        _add(tree.db, "psk", "spots", {"time": C1, "k": k, "mode": "FT8"},
             producer="psk-recorder")
    _add(tree.db, "psk", "spots", {"time": C1, "k": "msk", "mode": "MSK144"},
         producer="meteor-scatter")
    _switch(tree.sinks, "psk-recorder", "fill")
    _switch(tree.sinks, "meteor-scatter", "upload")
    (got,) = _batches(_src(tree))
    assert _keys(got, "psk.spots") == ["msk"]
    warns = [r.getMessage() for r in caplog.records
             if r.name == LOGGER and r.levelno == logging.WARNING]
    assert len(warns) == 1
    assert f"shipping {present}-only" in warns[0]
    assert "1 psk, 3 psk left out)" in warns[0]


def test_build_layout_defaults_to_the_manifests_sinks_dir_and_marker(tree):
    from hs_uploader.pipelines_d import load_layout

    etc = tree.tmp / "etc"
    (etc / "pipelines.d").mkdir(parents=True)
    manifest = etc / "pipelines.toml"
    manifest.write_text(
        '[identity]\ncall = "AC0G"\ngrid = "EM38ww"\n\n[[pipeline]]\n'
        'name = "wspr-wsprdaemon"\n'
        '[pipeline.source]\ntype = "wspr_cycle"\ninclude_psk = true\n'
        f'db_path = "{tree.db}"\n'
        '[pipeline.transport]\ntype = "wsprdaemon_tar"\n'
        'servers = ["gw1.example"]\nreceiver = "AC0G"\n')
    store = SqliteWatermarkStore(tree.tmp / "wm.db")
    layout = load_layout(manifest)
    assert layout.path == manifest
    pipes, refused = daemon.build_layout(layout, watermark=store)
    assert refused == [] and len(pipes) == 1
    assert pipes[0].source.sinks_dir == sinks_dir_for(manifest) == etc / "sinks"
    assert pipes[0].source.marker == sinkswitch.marker_path()
    # Passed paths win.
    pipes, _ = daemon.build_layout(
        layout, watermark=store,
        paths=daemon.SinkPaths(tree.sinks, tree.marker))
    assert pipes[0].source.sinks_dir == tree.sinks
    assert pipes[0].source.marker == tree.marker


# ---- rider timing (psk-rider-loss, 2026-11-29) -------------------------------
#
# The sink writer stores a psk row's time with datetime.isoformat(), so it ends
# "+00:00"; the cycles come from WSPR rows, which end "Z".  Compared as text,
# "...T00:00:00+00:00" sorts below "...T00:00:00Z", so a rider timed exactly on
# its cycle's start fell into the previous cycle's window -- shipped before the
# row existed -- and never rode.  And a cycle shipped as soon as its WSPR rows
# existed, a few seconds after it ended, so a rider written later than that
# (meteor-scatter flushes a 15 s cycle 10 s after its first spot) never rode.


def _clock(iso):
    from datetime import datetime
    t = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return lambda: t


def test_a_rider_on_the_cycle_start_rides_with_its_own_cycle(tree):
    for cyc in (C1, C2):
        _add(tree.db, "wspr", "noise", {"time": cyc, "k": f"n-{cyc}"},
             producer="wspr-recorder")
    _add(tree.db, "psk", "spots", {"time": "2026-01-05T00:00:00+00:00",
                                   "k": "on-start"}, producer="meteor-scatter")
    _add(tree.db, "psk", "spots", {"time": "2026-01-05T00:01:45+00:00",
                                   "k": "mid"}, producer="meteor-scatter")
    _add(tree.db, "psk", "spots", {"time": "2026-01-05T00:02:00+00:00",
                                   "k": "next-start"}, producer="meteor-scatter")
    src = WsprCycleSource(db_path=tree.db, include_psk=True, sinks_dir=tree.sinks,
                          marker=tree.tmp / "absent")
    b1, b2 = _batches(src)
    assert _keys(b1, "psk.spots") == ["on-start", "mid"]
    assert _keys(b2, "psk.spots") == ["next-start"]


def test_a_cycle_with_riders_waits_for_late_riders(tree):
    _add(tree.db, "wspr", "noise", {"time": C1, "k": "n1"}, producer="wspr-recorder")
    _add(tree.db, "psk", "spots", {"time": "2026-01-05T00:01:30+00:00", "k": "early"},
         producer="meteor-scatter")
    kw = dict(db_path=tree.db, include_psk=True, sinks_dir=tree.sinks,
              marker=tree.tmp / "absent")
    # 10 s after C1 ends its WSPR rows are in, but a rider may still be coming.
    assert _batches(WsprCycleSource(now_fn=_clock("2026-01-05T00:02:10Z"), **kw)) == []
    # The last MSK144 slot of the cycle lands 25 s after the cycle ends.
    _add(tree.db, "psk", "spots", {"time": "2026-01-05T00:01:45+00:00", "k": "late"},
         producer="meteor-scatter")
    (b,) = _batches(WsprCycleSource(now_fn=_clock("2026-01-05T00:03:01Z"), **kw))
    assert _keys(b, "psk.spots") == ["early", "late"]
    assert _keys(b, "wspr.noise") == ["n1"]


def test_without_riders_a_cycle_ships_as_soon_as_it_ends(tree):
    _add(tree.db, "wspr", "noise", {"time": C1, "k": "n1"}, producer="wspr-recorder")
    src = WsprCycleSource(db_path=tree.db, now_fn=_clock("2026-01-05T00:02:10Z"))
    (b,) = _batches(src)
    assert _keys(b, "wspr.noise") == ["n1"]


# ---- a window with psk rows and no WSPR rows (WB6CXC-7, 2026-12-11) -------
#
# radiod restarted at 19:03Z and the clients after it, so WSPR wrote nothing
# for the 19:04 cycle; meteor-scatter's 19:05:00 MSK144 spot had no cycle to
# ride, the cursor moved past it, and the trim deleted it.

C3 = "2026-01-05T00:04:00Z"


def _psk_row(db, iso, k, producer="meteor-scatter"):
    _add(db, "psk", "spots", {"time": iso, "k": k}, producer=producer)


def test_psk_rows_in_a_window_without_wspr_rows_still_ship(tree):
    _add(tree.db, "wspr", "noise", {"time": C1, "k": "n1"}, producer="wspr-recorder")
    _psk_row(tree.db, "2026-01-05T00:02:15+00:00", "msk-orphan")
    _psk_row(tree.db, "2026-01-05T00:03:30+00:00", "ft8-orphan", "psk-recorder")
    _add(tree.db, "wspr", "noise", {"time": C3, "k": "n3"}, producer="wspr-recorder")
    src = WsprCycleSource(db_path=tree.db, include_psk=True, sinks_dir=tree.sinks,
                          marker=tree.tmp / "absent")
    got = _batches(src)
    assert [b.cursor_after for b in got] == [C1.encode(), C2.encode(), C3.encode()]
    assert [r.table for r in got[1].records] == ["psk.spots", "psk.spots"]
    assert _keys(got[1]) == ["msk-orphan", "ft8-orphan"]


def test_a_psk_window_that_has_wspr_rows_ships_once(tree):
    # The WSPR cycle reads "...Z" and the psk row "+00:00": one instant.
    _add(tree.db, "wspr", "noise", {"time": C1, "k": "n1"}, producer="wspr-recorder")
    _psk_row(tree.db, "2026-01-05T00:00:00+00:00", "on-start")
    _psk_row(tree.db, "2026-01-05T00:01:00+00:00", "mid")
    src = WsprCycleSource(db_path=tree.db, include_psk=True, sinks_dir=tree.sinks,
                          marker=tree.tmp / "absent")
    (b,) = _batches(src)
    assert b.cursor_after == C1.encode()
    assert _keys(b) == ["n1", "on-start", "mid"]


def test_a_psk_only_window_left_out_by_the_gate_ships_nothing(tree):
    _psk_row(tree.db, "2026-01-05T00:02:15+00:00", "ft8-fill", "psk-recorder")
    _add(tree.db, "wspr", "noise", {"time": C3, "k": "n3"}, producer="wspr-recorder")
    _switch(tree.sinks, "psk-recorder", "fill")
    assert [_keys(b) for b in _batches(_src(tree))] == [["n3"]]
    # The same window with its producer at upload ships.
    _switch(tree.sinks, "psk-recorder", "upload")
    assert [_keys(b) for b in _batches(_src(tree))] == [["ft8-fill"], ["n3"]]


def test_a_psk_only_window_waits_for_late_riders(tree):
    _psk_row(tree.db, "2026-01-05T00:02:15+00:00", "early")
    kw = dict(db_path=tree.db, include_psk=True, sinks_dir=tree.sinks,
              marker=tree.tmp / "absent")
    assert _batches(WsprCycleSource(now_fn=_clock("2026-01-05T00:04:10Z"), **kw)) == []
    (b,) = _batches(WsprCycleSource(now_fn=_clock("2026-01-05T00:05:01Z"), **kw))
    assert b.cursor_after == C2.encode() and _keys(b) == ["early"]


def test_without_include_psk_a_psk_only_window_is_not_a_cycle(tree):
    _psk_row(tree.db, "2026-01-05T00:02:15+00:00", "msk")
    _add(tree.db, "wspr", "noise", {"time": C3, "k": "n3"}, producer="wspr-recorder")
    src = WsprCycleSource(db_path=tree.db, sinks_dir=tree.sinks,
                          marker=tree.tmp / "absent")
    assert [b.cursor_after for b in _batches(src)] == [C3.encode()]


def test_a_psk_only_window_logs_that_it_has_no_wspr_rows(tree, caplog):
    _psk_row(tree.db, "2026-01-05T00:02:15+00:00", "msk")
    src = WsprCycleSource(db_path=tree.db, include_psk=True, sinks_dir=tree.sinks,
                          marker=tree.tmp / "absent")
    with caplog.at_level(logging.INFO, logger=LOGGER):
        _batches(src)
    assert any("no WSPR rows" in r.getMessage() for r in caplog.records
               if r.name == LOGGER)


# ---- the psk queries and the cycle-time index ------------------------------


def test_riders_at_the_cycle_edges_in_either_utc_spelling(tree):
    """[start, next start) holds for "Z", "+00:00" and fractional seconds."""
    _add(tree.db, "wspr", "noise", {"time": C1, "k": "n"}, producer="wspr-recorder")
    _switch(tree.sinks, "meteor-scatter", "upload")
    for iso, k in (("2026-01-04T23:59:59+00:00", "before"),
                   ("2026-01-04T23:59:59.999+00:00", "before-frac"),
                   ("2026-01-05T00:00:00+00:00", "start"),
                   ("2026-01-05T00:00:00Z", "start-z"),
                   ("2026-01-05T00:00:00.250+00:00", "start-frac"),
                   ("2026-01-05T00:01:59.900+00:00", "end-frac"),
                   ("2026-01-05T00:01:59Z", "end-z"),
                   ("2026-01-05T00:02:00+00:00", "next"),
                   ("2026-01-05T00:02:00Z", "next-z")):
        _psk_row(tree.db, iso, k)
    by_cycle = {b.records[0].columns["time"]: _keys(b, "psk.spots")
                for b in _batches(_src(tree)) if "n" in _keys(b)}
    assert sorted(by_cycle[C1]) == sorted(
        ["start", "start-z", "start-frac", "end-frac", "end-z"])


def test_every_psk_query_bounds_the_cycle_time_index(tree):
    """A psk query that julianday() alone bounds parses every stored psk row
    (AC0G-B4 2026-12-15: 764 000 rows, 3.6 s of CPU every pump)."""
    _cycle(tree.db)
    src = _src(tree)
    conn = src._connect()
    seen = []
    conn.set_trace_callback(seen.append)
    assert _batches(src)
    conn.set_trace_callback(None)
    psk = [q for q in seen if "target_db = 'psk'" in q and q.startswith("SELECT")]
    assert len(psk) >= 2, seen      # the window search and the cycle's riders
    for q in psk:
        plan = " ".join(r[3] for r in conn.execute("EXPLAIN QUERY PLAN " + q))
        assert "idx_pending_uploads_cycle_time" in plan and "<expr>>?" in plan, (q, plan)


@pytest.mark.parametrize("iso,text", [
    ("2026-01-05T00:00:00Z", "2026-01-05T00:00:00"),
    ("2026-01-05T00:00:00.750+00:00", "2026-01-05T00:00:00"),
    ("2026-01-05T02:00:00+02:00", "2026-01-05T00:00:00"),
    ("not a time", "0001-01-01T00:00:00"),
])
def test_utc_text(iso, text):
    assert wspr_cycle._utc_text(iso) == text
