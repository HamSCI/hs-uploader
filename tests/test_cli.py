"""hs-uploader CLI: status / peek / reset-cursor / kick.

Each test invokes ``cli.main(argv)`` against a tmp watermark store.
``capsys`` captures the human-readable output.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from hs_uploader.cli import main
from hs_uploader.watermark import SqliteWatermarkStore


def _seed_store(path: Path) -> SqliteWatermarkStore:
    store = SqliteWatermarkStore(path)
    store._write_cursor(
        "ch:wspr.spots", "wsprnet", "wspr.spots",
        cursor=b'{"time":"2026-05-08","tiebreak":"42"}',
        last_ack="2026-05-08T12:00:00+00:00",
    )
    store.record_attempt(
        ts="2026-05-08T12:00:00+00:00",
        source_id="ch:wspr.spots", dest_id="wsprnet", table="wspr.spots",
        outcome="acked", records=999, bytes_=12345, error=None,
    )
    return store


def test_status_shows_cursor(tmp_path, capsys):
    db = tmp_path / "wm.db"
    s = _seed_store(db); s.close()
    rc = main(["--state", str(db), "status"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "ch:wspr.spots" in out
    assert "wsprnet" in out
    assert "0 deliverable(s) pending retry" in out


def test_peek_shows_attempts(tmp_path, capsys):
    db = tmp_path / "wm.db"
    s = _seed_store(db); s.close()
    rc = main(["--state", str(db), "peek", "--limit", "10"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "acked" in out
    assert "ch:wspr.spots" in out
    assert "records=999" in out


def test_reset_cursor_drops_row(tmp_path, capsys):
    db = tmp_path / "wm.db"
    s = _seed_store(db); s.close()
    rc = main([
        "--state", str(db),
        "reset-cursor",
        "--source", "ch:wspr.spots",
        "--dest", "wsprnet",
        "--table", "wspr.spots",
    ])
    assert rc == 0
    # Verify the row is gone.
    s2 = SqliteWatermarkStore(db)
    assert s2.get_cursor("ch:wspr.spots", "wsprnet", "wspr.spots") == b""


def test_reset_cursor_unknown_returns_1(tmp_path, capsys):
    db = tmp_path / "wm.db"
    s = _seed_store(db); s.close()
    rc = main([
        "--state", str(db),
        "reset-cursor",
        "--source", "no-such-source",
        "--dest", "no-such-dest",
        "--table", "no-such-table",
    ])
    assert rc == 1


def test_kick_bumps_deliverables(tmp_path, capsys):
    db = tmp_path / "wm.db"
    store = _seed_store(db)
    store.enqueue_deliverable(
        pipeline="p", payload_blob=b"x",
        enqueued_at="2026-05-08T11:00:00+00:00",
        next_attempt_at="2099-01-01T00:00:00+00:00",  # far future
    )
    store.close()

    rc = main(["--state", str(db), "kick"])
    assert rc == 0
    # The deliverable should now be due immediately.
    s2 = SqliteWatermarkStore(db)
    d = s2.pop_due_deliverable("p", now="2026-05-08T12:00:00+00:00")
    assert d is not None
    assert d.payload_blob == b"x"


def test_status_on_missing_state_errors_for_mutating_cmds(tmp_path, capsys):
    """reset-cursor on a non-existent state file is an error."""
    rc = main([
        "--state", str(tmp_path / "ghost.db"),
        "reset-cursor",
        "--source", "x", "--dest", "y", "--table", "z",
    ])
    assert rc == 2


# ── purge-dead-letters (sigmond v3.72 #1) ────────────────────────────────
# A dead letter never leaves the store on its own.  Clearing them used to be
# a hand-typed sqlite3 one-liner per station (2026-10-14: 390 rows on four
# stations).  The command saves the rows as SQL that restores them, and
# deletes only after that file is safely written.

import os
import sqlite3


def _seed_dead(path: Path, rows) -> None:
    store = SqliteWatermarkStore(path)
    try:
        for ts, pipeline in rows:
            store.send_to_dead_letter(ts=ts, pipeline=pipeline,
                                      payload_blob=b"it's\x00binary",
                                      final_error="can't log in: Permission denied (publickey)")
    finally:
        store.close()


def _dead(path: Path):
    with sqlite3.connect(path) as c:
        return sorted(c.execute("SELECT ts, pipeline FROM dead_letter"))


def _backups(d: Path):
    return sorted(d.glob("dead_letter-*.sql"))


OLD = ("2026-10-01T00:00:00+00:00", "heartbeat")
NEW = ("2026-10-14T11:00:00+00:00", "heartbeat")
OTHER = ("2026-10-02T00:00:00+00:00", "wsprnet")


def test_purge_removes_all_and_saves_them(tmp_path, capsys):
    db = tmp_path / "wm.db"
    _seed_dead(db, [OLD, NEW, OTHER])

    rc = main(["--state", str(db), "purge-dead-letters"])

    assert rc == 0
    assert _dead(db) == []
    [backup] = _backups(tmp_path)
    out = capsys.readouterr().out
    assert "3 dead letter(s)" in out and backup.name in out


def test_purge_backup_restores_the_rows_byte_for_byte(tmp_path):
    db = tmp_path / "wm.db"
    _seed_dead(db, [OLD, OTHER])
    main(["--state", str(db), "purge-dead-letters"])
    [backup] = _backups(tmp_path)

    fresh = tmp_path / "fresh.db"
    SqliteWatermarkStore(fresh).close()
    with sqlite3.connect(fresh) as c:
        c.executescript(backup.read_text())
        rows = sorted(c.execute(
            "SELECT ts, pipeline, payload_blob, final_error FROM dead_letter"))

    assert [(r[0], r[1]) for r in rows] == sorted([OLD, OTHER])
    assert all(r[2] == b"it's\x00binary" for r in rows)
    assert all(r[3] == "can't log in: Permission denied (publickey)" for r in rows)


def test_purge_before_keeps_newer_rows(tmp_path):
    db = tmp_path / "wm.db"
    _seed_dead(db, [OLD, NEW])

    main(["--state", str(db), "purge-dead-letters",
          "--before", "2026-10-10T00:00:00+00:00"])

    assert _dead(db) == [NEW]


def test_purge_pipeline_keeps_other_pipelines(tmp_path):
    db = tmp_path / "wm.db"
    _seed_dead(db, [OLD, OTHER])

    main(["--state", str(db), "purge-dead-letters", "--pipeline", "heartbeat"])

    assert _dead(db) == [OTHER]


def test_purge_nothing_matching_writes_no_file(tmp_path, capsys):
    db = tmp_path / "wm.db"
    _seed_dead(db, [NEW])

    rc = main(["--state", str(db), "purge-dead-letters", "--pipeline", "nope"])

    assert rc == 0
    assert _backups(tmp_path) == []
    assert _dead(db) == [NEW]
    assert "nothing to purge" in capsys.readouterr().out


def test_purge_deletes_nothing_when_the_backup_cannot_be_written(tmp_path):
    if os.geteuid() == 0:
        import pytest
        pytest.skip("root ignores directory permissions")
    # The store stays writable; only the backup's directory refuses.  A
    # read-only store directory would also block sqlite's journal, so the
    # delete would fail by itself and the test would prove nothing.
    db = tmp_path / "wm.db"
    _seed_dead(db, [OLD])
    locked = tmp_path / "locked"
    locked.mkdir()
    os.chmod(locked, 0o555)
    try:
        rc = main(["--state", str(db), "purge-dead-letters",
                   "--backup-dir", str(locked)])
    finally:
        os.chmod(locked, 0o755)

    assert rc != 0
    assert _dead(db) == [OLD]


def test_purge_on_missing_state_errors(tmp_path, capsys):
    rc = main(["--state", str(tmp_path / "nope.db"), "purge-dead-letters"])
    assert rc == 2
    assert not (tmp_path / "nope.db").exists()


def test_purge_before_keeps_rows_whose_time_cannot_be_read(tmp_path):
    db = tmp_path / "wm.db"
    _seed_dead(db, [OLD, ("not-a-time", "heartbeat")])

    main(["--state", str(db), "purge-dead-letters",
          "--before", "2026-10-10T00:00:00+00:00"])

    assert _dead(db) == [("not-a-time", "heartbeat")]


def test_capabilities_prints_store_version(capsys):
    from hs_uploader.watermark import schema
    assert main(["capabilities"]) == 0
    assert capsys.readouterr().out == f"{schema.SCHEMA_VERSION}\n"


def _run_caps(*extra):
    import subprocess, sys, pathlib
    src = pathlib.Path(__file__).resolve().parent.parent / "src"
    return subprocess.run(
        [sys.executable, "-m", "hs_uploader.cli", "capabilities", *extra],
        capture_output=True, text=True, env={"PYTHONPATH": str(src)})


def test_capabilities_bare_prints_5():
    # spec test 20: a v3.73-v3.76 sigmond reads this as int(stdout.strip()).
    out = _run_caps()
    assert out.stdout == "5\n"
    assert int(out.stdout.strip()) == 5


def test_capabilities_features_names_what_this_release_does():
    out = _run_caps("--features")
    assert out.returncode == 0
    assert out.stdout == ("gate\npipelines.d\nsend-log-v3\nsender-key\n"
                          "sigmondb-hfdl-probe\nsigmondb-hfdl-squitter\n"
                          "sigmondb-scout\n"
                          "sigmondb-station-drift\n"
                          "sigmondb-station-status\n"
                          "sigmondb-tar\nswitch-files\n")
    assert out.stdout.splitlines() == sorted(out.stdout.splitlines())


def test_capabilities_lists_sigmondb_tar():
    assert "sigmondb-tar" in _run_caps("--features").stdout.splitlines()


def test_capabilities_lists_sigmondb_station_drift():
    # sigmond renders its drift pipeline only for an hs-uploader that says so.
    assert "sigmondb-station-drift" in _run_caps("--features").stdout.splitlines()


def test_capabilities_lists_sigmondb_station_status():
    # The station status rows ride the tar only from a release that says so.
    assert "sigmondb-station-status" in _run_caps("--features").stdout.split()


def test_capabilities_lists_sigmondb_scout():
    # The chirp scout's sweep and dwell rows ride the tar only from a release
    # that says so.
    assert "sigmondb-scout" in _run_caps("--features").stdout.splitlines()


def test_capabilities_lists_sigmondb_hfdl_probe():
    # The HFDL probe's frame, heard and listen rows ride the tar only from a
    # release that says so.
    assert "sigmondb-hfdl-probe" in _run_caps("--features").stdout.splitlines()


def test_capabilities_lists_sigmondb_hfdl_squitter():
    # hfdl-recorder's hfdl-sigmondb-squitter pipeline requires this word
    # (hfdl-recorder 402b8ea); without it sigmond renders no pipeline.
    assert "sigmondb-hfdl-squitter" in _run_caps("--features").stdout.splitlines()


# ---- sink status (spec 6.2) ----------------------------------------------------------

import json as _json


def _station_dir(tmp_path, *, clients=("c1",)):
    etc = tmp_path / "etc"
    etc.mkdir()
    m = etc / "pipelines.toml"
    m.write_text("".join(
        f'[[pipeline]]\nname = "p-{c}"\nbuilder = "x:y"\nclient = "{c}"\n'
        for c in clients))
    return m


def test_sink_status_without_sinks_dir_says_so(tmp_path, capsys):
    m = _station_dir(tmp_path)
    assert main(["sink", "status", "--manifest", str(m)]) == 0
    out = capsys.readouterr().out
    assert f"no switch files in {tmp_path / 'etc' / 'sinks'}" in out
    assert "  not enforced: no carry-over marker at " in out
    assert "c1: file missing, effective off, held by fault" in out


def test_sink_status_lists_site_and_each_client(tmp_path, capsys):
    from hs_uploader import sinkswitch
    m = _station_dir(tmp_path, clients=("c1", "c2"))
    sinks = tmp_path / "etc" / "sinks"
    sinkswitch.write_switch(sinks / "c1.toml", {"state": "upload"})
    sinkswitch.write_switch(sinks / "site.toml", {"state": "fill"})
    sinkswitch.write_switch(sinks / "only-file.toml", {"state": "off"})
    (sinks / "c3.toml").write_text("state = [bad\n")
    assert main(["sink", "status", "--json", "--manifest", str(m)]) == 0
    d = _json.loads(capsys.readouterr().out)
    by = {c["client"]: c for c in d["clients"]}
    assert d["site"]["state"] == "fill"
    assert by["c1"]["file_state"] == "upload"
    assert by["c1"]["effective"] == "fill"            # site limits it
    assert by["c1"]["held_by"] == "site"
    assert by["c2"]["file_state"] == "missing"
    assert by["c2"]["effective"] == "off"
    assert by["only-file"]["effective"] == "off"
    assert by["only-file"]["pipelines"] == []
    assert by["c3"]["error"] and by["c3"]["file_state"] == "error"
    assert d["enforced"] is False and d["held_pipelines"] == []
    assert main(["sink", "status", "--manifest", str(m)]) == 0
    out = capsys.readouterr().out
    for word in ("site", "c1", "c2", "c3", "only-file", "not enforced"):
        assert word in out


def test_sink_status_sinks_flag_overrides_the_derived_directory(tmp_path, capsys):
    from hs_uploader import sinkswitch
    m = _station_dir(tmp_path)
    other = tmp_path / "elsewhere"
    sinkswitch.write_switch(other / "c1.toml", {"state": "upload"})
    assert main(["sink", "status", "--json", "--manifest", str(m),
                 "--sinks", str(other)]) == 0
    d = _json.loads(capsys.readouterr().out)
    assert d["clients"][0]["effective"] == "upload"
    assert d["sinks_dir"] == str(other)


def test_sink_status_counts_pipelines_without_a_client(tmp_path, capsys):
    m = _station_dir(tmp_path)
    m.write_text(m.read_text() + '[[pipeline]]\nname = "nc"\nbuilder = "x:y"\n')
    assert main(["sink", "status", "--manifest", str(m)]) == 0
    assert ("1 pipeline(s) carry no client; no switch applies to them: nc"
            in capsys.readouterr().out)
    assert main(["sink", "status", "--json", "--manifest", str(m)]) == 0
    assert _json.loads(capsys.readouterr().out)["no_client_pipelines"] == ["nc"]


def test_sink_status_manifest_read_failure_exits_2(tmp_path, capsys):
    m = tmp_path / "missing.toml"
    assert main(["sink", "status", "--json", "--manifest", str(m)]) == 2
    cap = capsys.readouterr()
    assert _json.loads(cap.out)["schema"] == 1
    assert f"cannot read {m}" in cap.err
    assert main(["sink", "status", "--manifest", str(m)]) == 2


# ---- reconcile ---------------------------------------------------------------


def _psws_manifest(tmp_path: Path) -> Path:
    m = tmp_path / "pipelines.toml"
    m.write_text(
        '[identity]\nstation_id = "S000082"\n\n'
        '[[pipeline]]\nname = "mag-psws"\n'
        f'[pipeline.source]\ntype = "filetree"\nroot = "{tmp_path}"\n'
        'pattern = "*.zip"\ntable = "mag.daily_zip"\n'
        '[pipeline.transport]\ntype = "psws_dataset"\ninstrument_id = "372"\n'
        'remote_path = "magData"\ntrigger_path = ""\n'
    )
    return m


def _reconcile_run(tmp_path, listed: bool, fail=False):
    import sys
    from datetime import datetime, timezone
    from unittest.mock import patch
    sys.path.insert(0, str(Path(__file__).parent))
    from test_transport_psws_magnetometer import FakeSftp
    db = tmp_path / "wm.db"
    store = SqliteWatermarkStore(db)
    store.record_delivery(
        pipeline="mag-psws", dataset="OBS2026-08-11T00:00", dest_id="d",
        files=[("magData/OBS2026-08-11T00:00.zip", 4)],
        sent_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        verdict="arrived")
    store.close()
    fake = FakeSftp(fail_call=1 if fail else None)
    if listed:
        fake.remote["magData/OBS2026-08-11T00:00.zip"] = 4
        fake.dirs.add("magData")
    man = _psws_manifest(tmp_path)
    with patch("subprocess.run", side_effect=fake):
        rc = main(["--state", str(db), "reconcile", "--manifest", str(man)])
    return rc


def test_cli_reconcile_exit_code(tmp_path, capsys):
    assert _reconcile_run(tmp_path, listed=False) == 1
    out = capsys.readouterr().out
    assert out.startswith("mag-psws OBS2026-08-11T00:00 missing ")
    d = tmp_path / "ok"
    d.mkdir()
    assert _reconcile_run(d, listed=True) == 0
    assert "mag-psws OBS2026-08-11T00:00 arrived " in capsys.readouterr().out


def test_cli_reconcile_without_psws_pipeline(tmp_path, capsys):
    man = tmp_path / "pipelines.toml"
    man.write_text("[identity]\nstation_id = \"S000082\"\n")
    rc = main(["--state", str(tmp_path / "wm.db"), "reconcile",
               "--manifest", str(man)])
    assert rc == 0
    assert "no pipeline to check" in capsys.readouterr().out


def test_cli_reconcile_listing_failure_exits_2(tmp_path, capsys):
    assert _reconcile_run(tmp_path, listed=True, fail=True) == 2
    out = capsys.readouterr().out
    assert out.startswith("mag-psws listing failed: ")
    assert "publickey" in out


def test_cli_reconcile_unexpected_error_is_not_a_traceback(tmp_path, capsys):
    from unittest.mock import patch
    from hs_uploader.transports.psws_magnetometer import PswsDatasetSftp
    with patch.object(PswsDatasetSftp, "reconcile",
                      side_effect=ValueError("bad row")):
        assert _reconcile_run(tmp_path, listed=True) == 2
    assert "mag-psws reconcile error: bad row" in capsys.readouterr().out


def test_cli_reconcile_help_documents_exits_and_user(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["reconcile", "--help"])
    assert exc.value.code == 0
    out = " ".join(capsys.readouterr().out.split())
    assert "Exit status: 0 every dataset reads arrived" in out
    assert " 1 a dataset reads missing, short or corrupt" in out
    assert " 2 the manifest could not be read, or a listing failed" in out
    assert "every dataset reads arrived" in out
    assert "short or corrupt" in out
    assert "listing failed" in out
    assert "hsupload" in out and "not root" in out
    assert "no deliveries rows" in out


# ---- reconcile: wsprdaemon receipts ------------------------------------------


def _wd_manifest(tmp_path: Path) -> Path:
    m = tmp_path / "pipelines.toml"
    m.write_text(
        '[identity]\nstation_id = "S000082"\ncall = "AC0G"\n'
        'grid = "EM38ww"\n\n'
        '[[pipeline]]\nname = "wd"\n'
        f'[pipeline.source]\ntype = "filetree"\nroot = "{tmp_path}"\n'
        'pattern = "*.txt"\ntable = "wspr.spots"\n'
        '[pipeline.transport]\ntype = "wsprdaemon_tar"\n'
        'servers = ["gw1"]\nupload_id = "X"\n'
    )
    return m


def _wd_reconcile(tmp_path, result, capsys):
    from unittest.mock import patch
    from hs_uploader.transports.wsprdaemon import WsprdaemonTarSftp
    man = _wd_manifest(tmp_path)
    with patch.object(WsprdaemonTarSftp, "reconcile", **result):
        rc = main(["--state", str(tmp_path / "wm.db"), "reconcile",
                   "--manifest", str(man)])
    return rc, capsys.readouterr().out


def test_cli_unknown_only_exits_0_and_says_no_receipts(tmp_path, capsys):
    # Three sends over two UTC days: the line counts days, not sends.
    from datetime import datetime, timedelta, timezone
    from hs_uploader.watermark.sqlite import SqliteWatermarkStore
    now = datetime.now(timezone.utc)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    tars = ["AC0G_B1_261216_1200.tbz", "AC0G_B1_261216_1202.tbz",
            "AC0G_B1_261217_1200.tbz"]
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    for tar, at in zip(tars, (now - timedelta(hours=25),
                              now - timedelta(hours=25, minutes=2),
                              now - timedelta(hours=1))):
        store.record_delivery(pipeline="wd", dataset=tar, dest_id="gw1",
                              files=[("/f", 1)], sent_at=at.strftime(fmt),
                              verdict="sent", sha256="aa" * 32)
    store.close()
    rc, out = _wd_reconcile(
        tmp_path, dict(return_value=[(t, "unknown") for t in tars]), capsys)
    assert rc == 0
    assert "wd AC0G_B1_261216_1200.tbz unknown" in out
    assert "3 unknown" in out
    assert "gateway publishes no receipts for 2 day(s)" in out


def test_cli_unknown_without_send_times_counts_sends(tmp_path, capsys):
    rc, out = _wd_reconcile(
        tmp_path, dict(return_value=[("AC0G_B1_261216_1200.tbz", "unknown"),
                                     ("AC0G_B1_261217_1200.tbz", "unknown")]),
        capsys)
    assert rc == 0
    assert "gateway publishes no receipts for 2 send(s)" in out


def test_cli_corrupt_exits_1(tmp_path, capsys):
    rc, out = _wd_reconcile(
        tmp_path, dict(return_value=[("2026-12-17", "corrupt"),
                                     ("2026-12-16", "arrived")]), capsys)
    assert rc == 1
    assert "wd 2026-12-17 corrupt" in out


def test_cli_fetch_failure_exits_2(tmp_path, capsys):
    from hs_uploader.transports.wsprdaemon import WsprdaemonTarSftp

    def refuse(self, identity, days=7, now=None):
        self.last_reconcile_error = "receipts fetch refused"
        return None

    rc, out = _wd_reconcile(tmp_path, dict(new=refuse), capsys)
    assert rc == 2
    assert "wd receipts fetch failed: receipts fetch refused" in out
    assert "listing failed" not in out
