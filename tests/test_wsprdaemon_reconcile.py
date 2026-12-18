"""Wsprdaemon transports record each send and reconcile against receipts.

A gateway writes ``receipts/<day>.tsv`` (one line per tar it saw, keyed by
sha256).  The transports record every accepted tar in ``deliveries`` with
the sha256 of the bytes sent, then fetch those files and judge each send.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from hs_uploader import StationIdentity
from hs_uploader.core import Record, RecordBatch
from hs_uploader.transports import wsprdaemon as wd
from hs_uploader.transports.wsprdaemon import WsprdaemonTarFtp, WsprdaemonTarSftp
from hs_uploader.watermark.sqlite import SqliteWatermarkStore

_CLOCK = datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc)


def _ident():
    return StationIdentity(call="AC0G/B1", grid="EM38ww",
                           ssh_key_file="/etc/hs-uploader/keys/id_ed25519")


def _batch(tmp_path: Path) -> RecordBatch:
    p = tmp_path / "HF1/14M/210508_1200_wd_spots.txt"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("wd spot line 1")
    rec = Record(table="wspr.spots", time=_CLOCK, columns={}, payload_path=p)
    return RecordBatch(records=(rec,), cursor_after=b"")


def _ok(*_a, **_k):
    return MagicMock(returncode=0, stdout=b"", stderr=b"")


def _store(tmp_path) -> SqliteWatermarkStore:
    return SqliteWatermarkStore(tmp_path / "wm.db")


def _sftp(tmp_path, **kw) -> WsprdaemonTarSftp:
    t = WsprdaemonTarSftp(servers=["gw1"], spool_root=tmp_path,
                          upload_id="X", **kw)
    t.delivery_pipeline = "wd"
    return t


def _fake_ftp():
    fake = MagicMock()
    fake.__enter__ = MagicMock(return_value=fake)
    fake.__exit__ = MagicMock(return_value=None)
    return fake


# ---- recording sends -------------------------------------------------------


def test_sftp_ship_records_delivery_with_sha(tmp_path):
    t = _sftp(tmp_path)
    t.delivery_log = store = _store(tmp_path)
    sent = {}
    real = t._sftp_put

    def spy(server, tar_path, tar_name, identity):
        sent["bytes"] = Path(tar_path).read_bytes()
        return real(server, tar_path, tar_name, identity)

    with patch("subprocess.run", side_effect=_ok), \
            patch.object(t, "_sftp_put", side_effect=spy), \
            patch.object(wd, "_utcnow", return_value=_CLOCK):
        out = t.ship(_batch(tmp_path), _ident())
    assert out.kind == "acked"
    (row,) = store.deliveries("wd", "")
    assert row.dataset == out.artifact
    assert row.dest_id == "gw1"
    assert row.verdict == "sent"
    assert row.sent_at == "2026-12-17T10:00:00Z"
    assert row.sha256 == hashlib.sha256(sent["bytes"]).hexdigest()
    assert row.files == [(f"uploads/{out.artifact}", len(sent["bytes"]))]


def test_pipeline_falls_back_to_transport_name(tmp_path):
    t = WsprdaemonTarSftp(servers=["gw1"], spool_root=tmp_path, upload_id="X")
    t.delivery_log = store = _store(tmp_path)
    with patch("subprocess.run", side_effect=_ok):
        t.ship(_batch(tmp_path), _ident())
    assert len(store.deliveries(t.name, "")) == 1


def test_replay_path_records_delivery(tmp_path):
    t = _sftp(tmp_path)
    t.delivery_log = store = _store(tmp_path)
    blob = b"some tar bytes"
    with patch("subprocess.run", side_effect=_ok), \
            patch.object(wd, "_utcnow", return_value=_CLOCK):
        out = t.replay(blob, _ident())
    (row,) = store.deliveries("wd", "")
    assert row.dataset == out.artifact
    assert row.sha256 == hashlib.sha256(blob).hexdigest()
    assert row.dest_id == "gw1"


def test_failed_ship_records_nothing(tmp_path):
    t = _sftp(tmp_path)
    t.delivery_log = store = _store(tmp_path)
    down = MagicMock(returncode=1, stdout=b"refused", stderr=b"")
    with patch("subprocess.run", return_value=down):
        out = t.ship(_batch(tmp_path), _ident())
    assert out.kind == "retry_later"
    assert store.deliveries("wd", "") == []


def test_ftp_fallback_records_delivery_with_ftp_server(tmp_path):
    ftp = WsprdaemonTarFtp(servers=["ftp.example"], spool_root=tmp_path,
                           ftp_password="s", upload_id="X")
    t = _sftp(tmp_path, fallback_ftp=ftp)
    t.delivery_log = store = _store(tmp_path)
    # Even a fallback wired with its own log must not record twice.
    ftp.delivery_log = store
    ftp.delivery_pipeline = "wd"
    fake = _fake_ftp()
    got = {}
    fake.storbinary.side_effect = lambda cmd, fh: got.update(data=fh.read())
    down = MagicMock(returncode=1, stdout=b"refused", stderr=b"")
    calls = []
    real = store.record_delivery

    def spy(**kw):
        calls.append(kw)
        return real(**kw)

    with patch("subprocess.run", return_value=down), \
            patch("ftplib.FTP", lambda timeout=None: fake), \
            patch.object(store, "record_delivery", side_effect=spy):
        out = t.ship(_batch(tmp_path), _ident())
    assert out.kind == "acked"
    assert len(calls) == 1
    (row,) = store.deliveries("wd", "")
    assert row.dest_id.startswith("ftp:")
    assert row.dest_id == "ftp:ftp.example"
    assert row.sha256 == hashlib.sha256(got["data"]).hexdigest()
    assert row.files == [(f"upload/{out.artifact}", len(got["data"]))]


def test_ftp_transport_records_its_own_ship(tmp_path):
    ftp = WsprdaemonTarFtp(servers=["ftp.example"], spool_root=tmp_path,
                           ftp_password="s", upload_id="X")
    ftp.delivery_log = store = _store(tmp_path)
    ftp.delivery_pipeline = "wdftp"
    fake = _fake_ftp()
    with patch("ftplib.FTP", lambda timeout=None: fake):
        out = ftp.ship(_batch(tmp_path), _ident())
    (row,) = store.deliveries("wdftp", "")
    assert row.dest_id == "ftp:ftp.example" and row.dataset == out.artifact


def test_store_below_v5_records_nothing_and_ship_still_acks(tmp_path):
    t = _sftp(tmp_path)
    log = MagicMock()
    log.supports_receipts = False
    t.delivery_log = log
    with patch("subprocess.run", side_effect=_ok):
        out = t.ship(_batch(tmp_path), _ident())
    assert out.kind == "acked"
    log.record_delivery.assert_not_called()


def test_store_error_never_changes_outcome(tmp_path):
    t = _sftp(tmp_path)
    log = MagicMock()
    log.supports_receipts = True
    log.record_delivery.side_effect = RuntimeError("disk full")
    t.delivery_log = log
    batch = _batch(tmp_path)   # one batch: the tar carries file mtimes
    with patch("subprocess.run", side_effect=_ok):
        out = t.ship(batch, _ident())
    with patch("subprocess.run", side_effect=_ok):
        plain = WsprdaemonTarSftp(servers=["gw1"], spool_root=tmp_path,
                                  upload_id="X").ship(batch, _ident())
    assert out == plain
    assert log.record_delivery.called


# ---- fetching receipts -----------------------------------------------------


def test_fetch_receipts_sftp_batch_uses_dash_get_and_receipts_dir():
    t = WsprdaemonTarSftp(servers=["gw1"], upload_id="X")
    seen = {}

    def fake_run(cmd, input, capture_output, timeout):
        seen.update(cmd=cmd, input=input.decode(), timeout=timeout)
        for line in seen["input"].splitlines():
            if line.startswith("-get "):
                _, _remote, local = line.split()
                Path(local).write_text(f"from {_remote}\n")
        return _ok()

    with patch("subprocess.run", side_effect=fake_run):
        got = t.fetch_receipts("gw1", ["2026-12-18", "2026-12-19"], _ident())
    assert "-get receipts/2026-12-18.tsv " in seen["input"]
    assert "-get receipts/2026-12-19.tsv " in seen["input"]
    assert seen["input"].rstrip().endswith("quit")
    assert seen["timeout"] == 300
    # The put's login and key, never another user's.
    assert seen["cmd"][-1] == "AC0G_B1@gw1"
    assert "/etc/hs-uploader/keys/id_ed25519" in seen["cmd"]
    assert got == {"2026-12-18": "from receipts/2026-12-18.tsv\n",
                   "2026-12-19": "from receipts/2026-12-19.tsv\n"}


def test_fetch_receipts_sftp_uses_put_user_and_key():
    t = WsprdaemonTarSftp(servers=["gw1"], upload_id="X")
    seen = {}

    def fake_run(cmd, input, capture_output, timeout):
        seen["cmd"] = cmd
        return _ok()

    with patch("subprocess.run", side_effect=fake_run):
        got = t.fetch_receipts("gw1", ["2026-12-18"], identity=_ident())
    assert got == {}
    assert seen["cmd"][-1] == "AC0G_B1@gw1"
    assert "/etc/hs-uploader/keys/id_ed25519" in seen["cmd"]


def _alive(cmd):
    return [a for a in cmd if a.startswith("ServerAlive")]


@pytest.mark.parametrize("multiplex", ["1", "0"])
def test_fetch_receipts_sftp_keepalive_is_15_and_3_exactly_once(
        multiplex, monkeypatch, tmp_path):
    monkeypatch.setenv("HS_UPLOADER_SSH_MULTIPLEX", multiplex)
    ctl = {"ssh_control_dir": Path("/tmp/ctl")} if multiplex == "1" else {}
    t = WsprdaemonTarSftp(servers=["gw1"], upload_id="X", **ctl)
    assert (t._ssh_control_path is None) == (multiplex == "0")
    seen = {}

    def fake_run(cmd, input, capture_output, timeout):
        seen["cmd"] = cmd
        return _ok()

    with patch("subprocess.run", side_effect=fake_run):
        t.fetch_receipts("gw1", ["2026-12-18"], _ident())
    assert _alive(seen["cmd"]) == ["ServerAliveInterval=15",
                                   "ServerAliveCountMax=3"]


@pytest.mark.parametrize("multiplex,want", [
    ("1", [f"ServerAliveInterval={wd.SSH_SERVER_ALIVE_INTERVAL}",
           f"ServerAliveCountMax={wd.SSH_SERVER_ALIVE_COUNT_MAX}"]),
    ("0", []),
])
def test_put_keepalive_unchanged(multiplex, want, monkeypatch, tmp_path):
    monkeypatch.setenv("HS_UPLOADER_SSH_MULTIPLEX", multiplex)
    ctl = {"ssh_control_dir": Path("/tmp/ctl")} if multiplex == "1" else {}
    t = WsprdaemonTarSftp(servers=["gw1"], spool_root=tmp_path, upload_id="X",
                          **ctl)
    assert (t._ssh_control_path is None) == (multiplex == "0")
    seen = {}

    def fake_run(cmd, input, capture_output, timeout):
        seen["cmd"] = cmd
        return _ok()

    with patch("subprocess.run", side_effect=fake_run):
        t.ship(_batch(tmp_path), _ident())
    assert _alive(seen["cmd"]) == want
    if want:
        assert "ServerAliveInterval=30" in seen["cmd"]


def test_fetch_receipts_sftp_requires_identity():
    t = WsprdaemonTarSftp(servers=["gw1"], upload_id="X")
    with patch("subprocess.run", side_effect=AssertionError("no session")):
        with pytest.raises(TypeError):
            t.fetch_receipts("gw1", ["2026-12-18"])


def test_fetch_receipts_ftp_accepts_and_ignores_identity():
    ftp = WsprdaemonTarFtp(servers=["ftp.example"], ftp_password="s")
    fake = _fake_ftp()
    fake.retrbinary.side_effect = lambda cmd, cb: cb(b"x\n")
    with patch("ftplib.FTP", lambda timeout=None: fake):
        got = ftp.fetch_receipts("ftp:ftp.example", ["2026-12-18"], _ident())
    assert got == {"2026-12-18": "x\n"}
    assert fake.login.call_args.kwargs["user"] == ftp.ftp_user


def test_fetch_receipts_sftp_missing_day_is_absent():
    t = WsprdaemonTarSftp(servers=["gw1"], upload_id="X",
                          remote_path="/uploads/")

    def fake_run(cmd, input, capture_output, timeout):
        assert "-get /receipts/2026-12-18.tsv " in input.decode()
        for line in input.decode().splitlines():
            if line.startswith("-get ") and "12-18" in line:
                Path(line.split()[2]).write_text("x\n")
        return _ok()

    with patch("subprocess.run", side_effect=fake_run):
        got = t.fetch_receipts("gw1", ["2026-12-18", "2026-12-19"], _ident())
    assert got == {"2026-12-18": "x\n"}


def test_fetch_receipts_sftp_rc_nonzero_is_none():
    t = WsprdaemonTarSftp(servers=["gw1"], upload_id="X")
    bad = MagicMock(returncode=255, stdout=b"",
                    stderr=b"Permission denied (publickey).")
    with patch("subprocess.run", return_value=bad):
        assert t.fetch_receipts("gw1", ["2026-12-18"], _ident()) is None


def test_fetch_receipts_sftp_cleans_up_tmpdir():
    t = WsprdaemonTarSftp(servers=["gw1"], upload_id="X")
    dirs = []

    def fake_run(cmd, input, capture_output, timeout):
        for line in input.decode().splitlines():
            if line.startswith("-get "):
                local = Path(line.split()[2])
                dirs.append(local.parent)
                local.write_text("x\n")
        return _ok()

    with patch("subprocess.run", side_effect=fake_run):
        t.fetch_receipts("gw1", ["2026-12-18"], _ident())
    assert dirs and not dirs[0].exists()


def test_fetch_receipts_ftp_550_skips_day():
    import ftplib
    ftp = WsprdaemonTarFtp(servers=["ftp.example"], ftp_password="s",
                           upload_id="X")
    fake = _fake_ftp()
    hosts = []
    fake.connect.side_effect = lambda host: hosts.append(host)
    cmds = []

    def retr(cmd, cb):
        cmds.append(cmd)
        if "2026-12-19" in cmd:
            raise ftplib.error_perm("550 No such file")
        cb(b"line one\n")

    fake.retrbinary.side_effect = retr
    with patch("ftplib.FTP", lambda timeout=None: fake):
        got = ftp.fetch_receipts("ftp:ftp.example",
                                 ["2026-12-18", "2026-12-19"])
    assert hosts == ["ftp.example"]
    assert cmds == ["RETR receipts/2026-12-18.tsv", "RETR receipts/2026-12-19.tsv"]
    assert got == {"2026-12-18": "line one\n"}


def test_fetch_receipts_ftp_login_error_is_none():
    import ftplib
    ftp = WsprdaemonTarFtp(servers=["ftp.example"], ftp_password="s")
    fake = _fake_ftp()
    fake.login.side_effect = ftplib.error_perm("530 Login incorrect")
    with patch("ftplib.FTP", lambda timeout=None: fake):
        assert ftp.fetch_receipts("ftp:ftp.example", ["2026-12-18"]) is None
    fake.login.side_effect = None
    fake.connect.side_effect = OSError("refused")
    with patch("ftplib.FTP", lambda timeout=None: fake):
        assert ftp.fetch_receipts("ftp:ftp.example", ["2026-12-18"]) is None


# ---- reconcile -------------------------------------------------------------


def _receipt_line(name, data, verdict="queued"):
    sha = hashlib.sha256(data).hexdigest()
    return f"2026-12-17T10:00:05Z\tAC0G_B1\t{name}\t{len(data)}\t{sha}\t{verdict}\n"


def test_reconcile_end_to_end_arrived_and_unknown(tmp_path):
    t = _sftp(tmp_path)
    t.delivery_log = store = _store(tmp_path)
    blob = b"tar bytes sent on the 17th"
    with patch("subprocess.run", side_effect=_ok), \
            patch.object(wd, "_utcnow", return_value=_CLOCK):
        sent = t.replay(blob, _ident())
    # A second send, two days earlier, whose days have no receipt file.
    store.record_delivery(pipeline="wd", dataset="old.tbz", dest_id="gw1",
                          files=[("uploads/old.tbz", 3)],
                          sent_at="2026-12-15T10:00:00Z", verdict="sent",
                          sha256="ab" * 32)
    files = {"2026-12-17": _receipt_line(sent.artifact, blob)}
    asked = []

    def fake_run(cmd, input, capture_output, timeout):
        for line in input.decode().splitlines():
            if line.startswith("-get "):
                _, remote, local = line.split()
                day = remote.rsplit("/", 1)[1][:-4]
                asked.append(day)
                if day in files:
                    Path(local).write_text(files[day])
        return _ok()

    now = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)
    with patch("subprocess.run", side_effect=fake_run):
        got = t.reconcile(_ident(), now=now)
    assert dict(got) == {sent.artifact: "arrived", "old.tbz": "unknown"}
    assert t.last_reconcile_error == ""
    assert sorted(asked) == ["2026-12-15", "2026-12-16",
                             "2026-12-17", "2026-12-18"]
    rows = {r.dataset: r for r in store.deliveries("wd", "")}
    assert rows[sent.artifact].check_verdict == "arrived"
    assert rows["old.tbz"].check_verdict == ""


def test_reconcile_routes_ftp_dest_to_fallback(tmp_path):
    ftp = WsprdaemonTarFtp(servers=["ftp.example"], ftp_password="s")
    t = _sftp(tmp_path, fallback_ftp=ftp)
    t.delivery_log = store = _store(tmp_path)
    store.record_delivery(pipeline="wd", dataset="a.tbz",
                          dest_id="ftp:ftp.example", files=[("upload/a.tbz", 3)],
                          sent_at="2026-12-17T10:00:00Z", verdict="sent",
                          sha256="ab" * 32)
    seen = []

    def fb_fetch(server, days, identity=None):
        seen.append(server)
        return {}

    with patch.object(ftp, "fetch_receipts", side_effect=fb_fetch), \
            patch("subprocess.run", side_effect=AssertionError("no sftp")):
        got = t.reconcile(_ident(),
                          now=datetime(2026, 12, 18, 12, tzinfo=timezone.utc))
    assert seen == ["ftp:ftp.example"]
    assert got == [("a.tbz", "unknown")]


def test_reconcile_ftp_dest_without_fallback_fails(tmp_path):
    t = _sftp(tmp_path)
    t.delivery_log = store = _store(tmp_path)
    store.record_delivery(pipeline="wd", dataset="a.tbz",
                          dest_id="ftp:ftp.example", files=[("upload/a.tbz", 3)],
                          sent_at="2026-12-17T10:00:00Z", verdict="sent",
                          sha256="ab" * 32)
    got = t.reconcile(_ident(),
                      now=datetime(2026, 12, 18, 12, tzinfo=timezone.utc))
    assert got is None
    assert t.last_reconcile_error


def test_reconcile_failed_fetch_sets_last_error(tmp_path):
    t = _sftp(tmp_path)
    t.delivery_log = store = _store(tmp_path)
    store.record_delivery(pipeline="wd", dataset="a.tbz", dest_id="gw1",
                          files=[("uploads/a.tbz", 3)],
                          sent_at="2026-12-17T10:00:00Z", verdict="sent",
                          sha256="ab" * 32)
    bad = MagicMock(returncode=255, stdout=b"",
                    stderr=b"Permission denied (publickey).")
    with patch("subprocess.run", return_value=bad):
        got = t.reconcile(_ident(),
                          now=datetime(2026, 12, 18, 12, tzinfo=timezone.utc))
    assert got is None
    assert "Permission denied" in t.last_reconcile_error


def test_reconcile_no_log_is_empty(tmp_path):
    t = _sftp(tmp_path)
    assert t.reconcile(_ident()) == []
    ftp = WsprdaemonTarFtp(servers=["ftp.example"])
    assert ftp.reconcile(_ident()) == []


def test_ftp_reconcile_uses_own_fetch(tmp_path):
    ftp = WsprdaemonTarFtp(servers=["ftp.example"], ftp_password="s")
    ftp.delivery_log = store = _store(tmp_path)
    ftp.delivery_pipeline = "wdftp"
    store.record_delivery(pipeline="wdftp", dataset="a.tbz",
                          dest_id="ftp:ftp.example", files=[("upload/a.tbz", 3)],
                          sent_at="2026-12-17T10:00:00Z", verdict="sent",
                          sha256="ab" * 32)
    with patch.object(ftp, "fetch_receipts", return_value=None):
        got = ftp.reconcile(_ident(),
                            now=datetime(2026, 12, 18, 12, tzinfo=timezone.utc))
    assert got is None and ftp.last_reconcile_error


def test_reconcile_timeout_is_a_constructor_kwarg():
    assert WsprdaemonTarSftp(servers=["gw1"],
                             reconcile_timeout_sec=42).reconcile_timeout_sec == 42
    assert WsprdaemonTarFtp(servers=["f"],
                            reconcile_timeout_sec=42).reconcile_timeout_sec == 42
