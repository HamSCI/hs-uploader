"""WsprdaemonTarSftp / WsprdaemonTarFtp tests.

We mock ``subprocess.run`` to capture SFTP argv + stdin without a real
network, and ``ftplib.FTP`` to capture FTP commands.  The tar layout is
asserted by reading back the bytes the transport built.
"""

from __future__ import annotations

import io
import tarfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from hs_uploader import StationIdentity
from hs_uploader.core import Outcome, Record, RecordBatch
from hs_uploader.transports.wsprdaemon import (
    WsprdaemonTarFtp,
    WsprdaemonTarSftp,
    _arcname_for,
    _build_rx_site,
    build_wsprdaemon_tar,
    COMPRESSION_BZ2,
    COMPRESSION_ZSTD,
)


# Phase 2 PR 5: the transport now defaults to zstd compression. Tests
# that read tar bytes back must sniff the format rather than assume bz2.
_BZ2_MAGIC  = b"BZh"
_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"


def _open_tar_blob(blob: bytes) -> tarfile.TarFile:
    """Return a TarFile open on `blob` regardless of whether it's bz2
    or zstd compressed. Mirrors wsprdaemon-server's sniff logic."""
    if blob.startswith(_ZSTD_MAGIC):
        import zstandard
        raw = zstandard.ZstdDecompressor().decompress(blob)
        return tarfile.open(fileobj=io.BytesIO(raw), mode="r:")
    if blob.startswith(_BZ2_MAGIC):
        return tarfile.open(fileobj=io.BytesIO(blob), mode="r:bz2")
    raise ValueError(f"unknown tar magic: {blob[:8]!r}")


def _ident(call="AC0G/B1", grid="EM38ww", key="/etc/hs-uploader/keys/id_ed25519"):
    return StationIdentity(call=call, grid=grid, ssh_key_file=key)


def _spool_with_files(tmp_path: Path) -> tuple[Path, list[Record]]:
    files = []
    layout = [
        ("HF1/14M/210508_1200_wd_spots.txt", "wd spot line 1"),
        ("HF1/14M/210508_1202_wd_spots.txt", "wd spot line 2"),
        ("HF1/14M/noise/20210508_120000_noise.txt", "noise line"),
    ]
    records = []
    for rel, body in layout:
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(body)
        files.append(p)
        records.append(
            Record(
                table="wspr.spots",
                time=__import__("datetime").datetime.now(
                    tz=__import__("datetime").timezone.utc,
                ),
                columns={},
                payload_path=p,
            )
        )
    return tmp_path, records


# ---- pure helpers ----


def test_rx_site_format():
    assert _build_rx_site("AC0G/B1", "EM38ww") == "AC0G=B1_EM38ww"
    assert _build_rx_site("K1ABC", "FN42aa") == "K1ABC_FN42aa"
    assert _build_rx_site("AC0G/B1", "") == "AC0G=B1"


def test_arcname_spot(tmp_path):
    root = tmp_path
    p = tmp_path / "HF1" / "14M" / "210508_1200_wd_spots.txt"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.touch()
    assert _arcname_for(p, root=root, rx_site="AC0G=B1_EM38ww") == (
        "wspr/spots/AC0G=B1_EM38ww/HF1/14M/210508_1200_wd_spots.txt"
    )


def test_arcname_noise_renamed(tmp_path):
    root = tmp_path
    p = tmp_path / "HF1" / "14M" / "noise" / "20210508_120000_noise.txt"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.touch()
    # Server expects YYMMDD_HHMM (no seconds).
    assert _arcname_for(p, root=root, rx_site="X_Y") == (
        "wspr/noise/X_Y/HF1/14M/210508_1200_noise.txt"
    )


# ---- tar layout ----


def test_tar_layout_includes_config_and_files(tmp_path):
    root, records = _spool_with_files(tmp_path)
    paths = [r.payload_path for r in records]
    blob = build_wsprdaemon_tar(
        paths, root=root, rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = sorted(tf.getnames())
    # Mandatory config first.
    assert "uploads_config.txt" in names
    # client_upload_info.txt absent on the SFTP path.
    assert "client_upload_info.txt" not in names
    # All three spool files mapped to canonical arcnames.
    assert any(
        n.endswith("HF1/14M/210508_1200_wd_spots.txt") for n in names
    )
    assert any("HF1/14M/210508_1200_noise.txt" in n for n in names)


def test_tar_with_client_info(tmp_path):
    root, records = _spool_with_files(tmp_path)
    paths = [r.payload_path for r in records]
    blob = build_wsprdaemon_tar(
        paths, root=root, rx_site="X_Y",
        client_info=("AC0G/B1", "ssh-ed25519 AAAAC3... fake"),
    )
    with _open_tar_blob(blob) as tf:
        info = tf.extractfile("client_upload_info.txt").read()
    assert b"reporter_id=AC0G/B1" in info
    assert b"ssh_public_key=ssh-ed25519 AAAAC3..." in info


# ---- WsprdaemonTarSftp ----


def test_sftp_ship_invokes_subprocess_with_correct_args(tmp_path):
    root, records = _spool_with_files(tmp_path)
    transport = WsprdaemonTarSftp(
        servers=["gw1.wsprdaemon.org"],
        spool_root=root,
        upload_id="AC0G_B1",
    )
    batch = RecordBatch(records=tuple(records), cursor_after=b"")

    captured = {}
    def fake_run(cmd, input, capture_output, timeout):
        captured["cmd"] = cmd
        captured["input"] = input
        out = MagicMock()
        out.returncode = 0
        out.stdout = b""
        out.stderr = b""
        return out

    with patch("subprocess.run", side_effect=fake_run):
        outcome = transport.ship(batch, _ident())

    assert outcome.kind == "acked"
    cmd = captured["cmd"]
    assert cmd[0] == "sftp"
    assert "-b" in cmd and "-" in cmd
    assert "BatchMode=yes" in " ".join(cmd)
    # SSH key option present.
    assert any("/etc/hs-uploader/keys/id_ed25519" in arg for arg in cmd)
    # Login as call-with-slash-replaced.
    assert cmd[-1] == "AC0G_B1@gw1.wsprdaemon.org"
    # Batch input has put + rename for .part-then-rename convention.
    text = captured["input"].decode()
    assert "put " in text
    assert text.count(".part") == 2  # .part appears in both put and rename src
    assert "rename " in text


def test_sftp_falls_through_servers_on_failure(tmp_path):
    root, records = _spool_with_files(tmp_path)
    transport = WsprdaemonTarSftp(
        servers=["gw1", "gw2"],
        spool_root=root,
        upload_id="X",
    )
    batch = RecordBatch(records=tuple(records), cursor_after=b"")

    calls = []
    def fake_run(cmd, input, capture_output, timeout):
        calls.append(cmd[-1])  # the user@host arg
        out = MagicMock()
        out.returncode = 1   # fail every time
        out.stdout = b"connection refused"
        out.stderr = b""
        return out

    with patch("subprocess.run", side_effect=fake_run):
        outcome = transport.ship(batch, _ident())

    assert outcome.kind == "retry_later"
    assert "AC0G_B1@gw1" in calls
    assert "AC0G_B1@gw2" in calls


def test_sftp_host_key_change_triggers_one_retry(tmp_path):
    root, records = _spool_with_files(tmp_path)
    transport = WsprdaemonTarSftp(
        servers=["gw1"],
        spool_root=root,
        upload_id="X",
    )
    batch = RecordBatch(records=tuple(records), cursor_after=b"")

    attempts = [0]
    def fake_run(cmd, input=None, capture_output=False, timeout=None):
        if cmd[0] == "ssh-keygen":
            # known_hosts cleanup — pretend it succeeded.
            out = MagicMock(); out.returncode = 0
            out.stdout = b""; out.stderr = b""
            return out
        attempts[0] += 1
        out = MagicMock()
        if attempts[0] == 1:
            out.returncode = 1
            out.stderr = b"REMOTE HOST IDENTIFICATION HAS CHANGED!"
            out.stdout = b""
        else:
            out.returncode = 0
            out.stderr = b""; out.stdout = b""
        return out

    with patch("subprocess.run", side_effect=fake_run):
        outcome = transport.ship(batch, _ident())

    assert outcome.kind == "acked"
    assert attempts[0] == 2  # initial + one retry


def test_sftp_serialize_for_retry_is_deterministic(tmp_path):
    root, records = _spool_with_files(tmp_path)
    transport = WsprdaemonTarSftp(
        servers=["gw1"],
        spool_root=root,
        upload_id="X",
    )
    batch = RecordBatch(records=tuple(records), cursor_after=b"")

    a = transport.serialize_for_retry(batch, _ident())
    b = transport.serialize_for_retry(batch, _ident())
    # Tarballs include mtime fields — they may differ on second build.
    # We only assert both are valid bzip2 tars containing the same set
    # of arcnames + the same uploads_config.txt body.
    def _names_and_config(blob):
        with _open_tar_blob(blob) as tf:
            names = sorted(tf.getnames())
            cfg = tf.extractfile("uploads_config.txt").read()
        return names, cfg
    assert _names_and_config(a) == _names_and_config(b)


# ---- WsprdaemonTarFtp ----


def test_ftp_ship_invokes_storbinary(tmp_path):
    root, records = _spool_with_files(tmp_path)
    transport = WsprdaemonTarFtp(
        servers=["gw2.wsprdaemon.org"],
        spool_root=root,
        ftp_password="secret",
        upload_id="AC0G_B1",
    )
    batch = RecordBatch(records=tuple(records), cursor_after=b"")

    captured = {}
    fake_ftp = MagicMock()
    def fake_ftp_init(timeout=None):
        return fake_ftp

    def fake_storbinary(cmd, fh):
        captured["cmd"] = cmd
        captured["bytes"] = fh.read()

    fake_ftp.__enter__ = MagicMock(return_value=fake_ftp)
    fake_ftp.__exit__ = MagicMock(return_value=None)
    fake_ftp.storbinary.side_effect = fake_storbinary

    with patch("ftplib.FTP", fake_ftp_init):
        outcome = transport.ship(batch, _ident())

    assert outcome.kind == "acked"
    fake_ftp.connect.assert_called_with("gw2.wsprdaemon.org")
    fake_ftp.login.assert_called_with(user="noisegraphs", passwd="secret")
    fake_ftp.set_pasv.assert_called_with(True)
    assert captured["cmd"].startswith("STOR upload/AC0G_B1_")
    assert captured["cmd"].endswith(".tbz")
    # Tar should contain client_upload_info.txt (FTP path adds it).
    with _open_tar_blob(captured["bytes"]) as tf:
        names = tf.getnames()
    assert "client_upload_info.txt" in names


def test_ftp_falls_through_servers_on_error(tmp_path):
    import ftplib
    root, records = _spool_with_files(tmp_path)
    transport = WsprdaemonTarFtp(
        servers=["gw1", "gw2"],
        spool_root=root,
        ftp_password="x",
    )
    batch = RecordBatch(records=tuple(records), cursor_after=b"")

    calls = []
    def fake_ftp_init(timeout=None):
        f = MagicMock()
        f.__enter__ = MagicMock(return_value=f)
        f.__exit__ = MagicMock(return_value=None)
        def conn(host):
            calls.append(host)
            raise OSError("network unreachable")
        f.connect.side_effect = conn
        return f

    with patch("ftplib.FTP", fake_ftp_init):
        outcome = transport.ship(batch, _ident())

    assert outcome.kind == "retry_later"
    assert calls == ["gw1", "gw2"]


# ---- SqliteSource (records carrying `columns`) path ----

from hs_uploader.transports.wsprdaemon import (  # noqa: E402
    build_wsprdaemon_tar_from_records,
    _format_extended_line,
    _derive_geo,
    _ts_from_iso,
)


def _row_v2(
    *,
    band: str = "30",
    mode: str = "W2",
    time: str = "2026-05-14T11:58:00Z",
    callsign: str = "VE7SAR",
    grid: str = "CN89",
    freq_hz: int = 10_140_125,
    snr: int = -22,
    dt: float = 0.27,
    drift_hz_per_s: float = 0.0,
    pwr_dbm: int = 33,
    sync_quality: float = 0.27,
    cycles: int = 1,
    jitter: int = 0,
    blocksize: int = 1,
    metric: float = 0.32,
    decodetype: int = 1,
    ipass: int = 0,
    nhardmin: int = 0,
    pkt_mode: int = 2,
) -> dict:
    return {
        "time": time, "band": band, "mode": mode,
        "callsign": callsign, "grid": grid,
        "frequency_hz": freq_hz, "snr_db": snr, "dt": dt,
        "drift_hz_per_s": drift_hz_per_s, "pwr_dbm": pwr_dbm,
        "sync_quality": sync_quality,
        "cycles": cycles, "jitter": jitter, "blocksize": blocksize,
        "metric": metric, "decodetype": decodetype, "ipass": ipass,
        "nhardmin": nhardmin, "pkt_mode": pkt_mode,
        "rx_call": "AC0G/B1", "rx_grid": "EM38ww",
        "schema_version": 2,
    }


def _record_from_row(row: dict):
    """SqliteSource yields a Record with columns set and payload_path=None."""
    from datetime import datetime, timezone
    return Record(
        table="wspr.spots",
        time=datetime.fromisoformat(row["time"].replace("Z", "+00:00")),
        columns=row,
        payload_path=None,
    )


def test_loc_to_lat_lon_matches_wd_extend_spots():
    """Geodesy: parity with wsprdaemon-client/bin/wd-extend-spots.

    EM38ww (AC0G's grid) should give the same lat/lon a v1 lookup
    produces — see wd-extend-spots._loc_to_lat_lon for the canonical
    formula.  We use the formula's output as ground truth here so any
    future drift is visible.
    """
    from hs_uploader.transports.wsprdaemon import _loc_to_lat_lon
    lat, lon = _loc_to_lat_lon("EM38ww")
    # Known-good values produced by wd-extend-spots' formula for EM38ww:
    assert abs(lat - 38.9375) < 0.01
    assert abs(lon - (-92.125)) < 0.01


def test_ts_from_iso_round_trip():
    d, h, fn = _ts_from_iso("2026-05-14T11:58:00Z")
    assert d == "260514"
    assert h == "1158"
    assert fn == "20260514_115800"


def test_extended_line_w2_has_34_whitespace_fields():
    line = _format_extended_line(_row_v2(), rx_call="AC0G/B1", rx_grid="EM38ww")
    # whitespace-split must yield 34 columns (the extended-format invariant).
    assert len(line.split()) == 34


@pytest.mark.parametrize("mode,pkt_mode", [("F2", 3), ("F5", 6), ("F15", 16), ("F30", 31)])
def test_tar_gives_every_fst4w_spot_the_34_field_line(mode, pkt_mode):
    """wd30's ingester skips any spot line under 34 fields (at DEBUG, so
    silently).  FST4W used to get the 11-field wsprnet short line, and no
    FST4W spot from a station on this path ever reached wsprdaemon.spots
    (AC0G-B4, KFS, KPH2, W2NAF-2; found 2026-11-11)."""
    rec = _record_from_row(_row_v2(band="40", mode=mode, pkt_mode=pkt_mode,
                                   sync_quality=426.8))
    blob = build_wsprdaemon_tar_from_records(
        [rec], rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_T3FD", rx_site="AC0G=B1_EM38ww")
    with _open_tar_blob(blob) as tf:
        name = next(n for n in tf.getnames() if n.endswith("_spots.txt"))
        parts = tf.extractfile(name).read().decode().split()
    assert len(parts) == 34
    assert parts[17] == str(pkt_mode)          # spot_pkt_mode, the server's `code`
    assert name.endswith(f"_{mode}_20260514_115800_wd_spots.txt")


@pytest.mark.parametrize("mode,pkt_mode", [("F15", 16), ("PKT16", 16)])
def test_tar_carries_wsprdaemon_code_and_the_real_name(mode, pkt_mode):
    """Field 17 keeps wsprdaemon's number; the file name says F15 even for
    a row wspr-recorder once named PKT16."""
    rec = _record_from_row(_row_v2(band="30", mode=mode, pkt_mode=pkt_mode))
    blob = build_wsprdaemon_tar_from_records(
        [rec], rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_T3FD", rx_site="AC0G=B1_EM38ww")
    with _open_tar_blob(blob) as tf:
        name = next(n for n in tf.getnames() if n.endswith("_spots.txt"))
        body = tf.extractfile(name).read().decode()
    assert "_F15_20260514_115800_wd_spots.txt" in name
    assert body.split()[17] == "16"


def test_tar_carries_wspr15_as_code_15():
    """WSPR-15 keeps wsprdaemon's legacy code 15, which F15 (16) never used."""
    rec = _record_from_row(_row_v2(band="2200", mode="W15", pkt_mode=15))
    blob = build_wsprdaemon_tar_from_records(
        [rec], rx_call="G3ZIL", rx_grid="IO90hw",
        receiver="KA9Q_T3FD", rx_site="G3ZIL_IO90hw")
    with _open_tar_blob(blob) as tf:
        name = next(n for n in tf.getnames() if n.endswith("_spots.txt"))
        parts = tf.extractfile(name).read().decode().split()
    assert "_W15_20260514_115800_wd_spots.txt" in name
    assert len(parts) == 34
    assert parts[17] == "15"


def test_tar_from_records_layout(tmp_path):
    rows = [
        _row_v2(band="30", mode="W2", callsign="VE7SAR"),
        _row_v2(band="30", mode="W2", callsign="N0STR", time="2026-05-14T11:58:00Z"),
        _row_v2(band="40", mode="F2", callsign="K2TQC",
                time="2026-05-14T11:58:00Z", pkt_mode=3),
    ]
    records = [_record_from_row(r) for r in rows]
    blob = build_wsprdaemon_tar_from_records(
        records,
        rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_T3FD",
        rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = set(tf.getnames())
    assert "uploads_config.txt" in names
    # W-mode rows are grouped into one _wd_spots.txt file
    assert any(
        n.startswith("wspr/spots/AC0G=B1_EM38ww/KA9Q_T3FD/30/")
        and n.endswith("_W2_20260514_115800_wd_spots.txt")
        for n in names
    )
    # F-mode rows get their own file, in the same extended form
    assert any(
        n.startswith("wspr/spots/AC0G=B1_EM38ww/KA9Q_T3FD/40/")
        and n.endswith("_F2_20260514_115800_wd_spots.txt")
        for n in names
    )


def test_tar_from_records_per_band_grouping(tmp_path):
    """Two W-mode rows from different bands at the same cycle land in
    separate per-band files, not merged."""
    records = [
        _record_from_row(_row_v2(band="30", mode="W2", callsign="A")),
        _record_from_row(_row_v2(band="40", mode="W2", callsign="B")),
    ]
    blob = build_wsprdaemon_tar_from_records(
        records,
        rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_T3FD",
        rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        bands = sorted(
            n.split("/")[4] for n in tf.getnames()
            if n.startswith("wspr/spots/")
        )
    assert bands == ["30", "40"]


def test_tar_from_records_per_receiver_rx_site(tmp_path):
    """Multi-RX merge: rows from different receivers (distinct rx_call /
    radiod_id) on the same band+cycle land under per-receiver RX_SITE
    subtrees, even though the uploader's own identity is the bare base
    call.  This is what lets ONE merge-uploader post the union to
    wsprnet as `AC0G` while wsprdaemon.org still sees per-receiver
    diversity attribution (AC0G/B4, /B5, /B6)."""
    def _rx_row(rx_call, radiod_id, snr):
        r = _row_v2(band="20", mode="W2", callsign="K7GXB", snr=snr)
        r["rx_call"] = rx_call
        r["radiod_id"] = radiod_id
        return r

    records = [
        _record_from_row(_rx_row("AC0G/B4", "B4-100-rx888mk2-status.local", -13)),
        _record_from_row(_rx_row("AC0G/B5", "bee1-status.local", -9)),
        _record_from_row(_rx_row("AC0G/B6", "bee2-status.local", -11)),
    ]
    # Uploader identity is the BARE merge call — must NOT leak into the
    # per-row RX_SITE attribution.
    blob = build_wsprdaemon_tar_from_records(
        records,
        rx_call="AC0G", rx_grid="EM38ww",
        receiver="merge", rx_site="AC0G_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        spot_names = sorted(
            n for n in tf.getnames() if n.startswith("wspr/spots/")
        )
    # Three distinct RX_SITE subtrees, one per receiver, none under the
    # bare uploader identity.
    rx_sites = sorted(n.split("/")[2] for n in spot_names)
    assert rx_sites == ["AC0G=B4_EM38ww", "AC0G=B5_EM38ww", "AC0G=B6_EM38ww"]
    # RECEIVER segment derives from radiod_id (mDNS suffix stripped).
    receivers = sorted(n.split("/")[3] for n in spot_names)
    assert receivers == ["B4-100-rx888mk2", "bee1", "bee2"]
    # The bare uploader identity never appears as an RX_SITE.
    assert not any("/AC0G_EM38ww/" in n for n in spot_names)


def test_sftp_ship_via_sqlite_source(tmp_path):
    """End-to-end: WsprdaemonTarSftp with no spool_root, records carry
    columns; receiver= is passed; SFTP fakery confirms upload happens."""
    rows = [_row_v2(callsign="VE7SAR")]
    records = [_record_from_row(r) for r in rows]
    batch = RecordBatch(records=tuple(records), cursor_after=b"cursor1")

    transport = WsprdaemonTarSftp(
        servers=["gw1.example"],
        receiver="KA9Q_T3FD",
        # spool_root deliberately omitted — SqliteSource path takes over.
    )

    captured = {}
    def fake_run(cmd, **kwargs):
        captured["cmd"] = cmd
        captured["stdin"] = kwargs.get("input", b"")
        result = MagicMock()
        result.returncode = 0
        result.stdout = b""
        result.stderr = b""
        return result

    with patch("subprocess.run", side_effect=fake_run):
        outcome = transport.ship(batch, _ident())

    assert outcome.kind == "acked"
    assert "sftp" in captured["cmd"][0]


def test_ship_falls_back_to_acked_when_batch_empty():
    """No payload_path AND no columns → nothing to do, acked."""
    transport = WsprdaemonTarSftp(servers=["gw1"], receiver="KA9Q_T3FD")
    # Record with empty columns + no payload_path: nothing shippable.
    empty = Record(
        table="wspr.spots",
        time=__import__("datetime").datetime.now(
            tz=__import__("datetime").timezone.utc,
        ),
        columns={}, payload_path=None,
    )
    batch = RecordBatch(records=(empty,), cursor_after=b"")
    outcome = transport.ship(batch, _ident())
    assert outcome.kind == "acked"


def _noise_row(
    *,
    band: str = "30",
    time: str = "2026-05-14T11:58:00Z",
    rms_noise_dbm: float = -85.5,
    fft_noise_dbm: float = -148.3,
    overload_count: int = 0,
) -> dict:
    return {
        "time": time, "band": band,
        "rms_noise_dbm": rms_noise_dbm,
        "fft_noise_dbm": fft_noise_dbm,
        "overload_count": overload_count,
        "rx_call": "AC0G/B1", "rx_grid": "EM38ww",
        "schema_version": 1,
    }


def _noise_record(row: dict):
    from datetime import datetime
    return Record(
        table="wspr.noise",
        time=datetime.fromisoformat(row["time"].replace("Z", "+00:00")),
        columns=row,
        payload_path=None,
    )


def test_noise_line_has_15_whitespace_fields():
    """v1's `_compute_noise_line` writes 15 columns; emit the same."""
    from hs_uploader.transports.wsprdaemon import _format_noise_line
    line = _format_noise_line(_noise_row())
    assert len(line.split()) == 15
    # Field 13 = rms_noise_dbm; field 14 = fft_noise_dbm.
    parts = line.split()
    assert abs(float(parts[12]) - (-85.5)) < 0.01
    assert abs(float(parts[13]) - (-148.3)) < 0.01
    assert parts[14] == "0"


def test_tar_from_records_includes_noise_files(tmp_path):
    """Mixed batch (spots + noise) lands them in their respective
    arcnames: wspr/spots/... and wspr/noise/..."""
    records = [
        _record_from_row(_row_v2(band="30", mode="W2", callsign="VE7SAR")),
        _noise_record(_noise_row(band="30")),
        _noise_record(_noise_row(band="40", rms_noise_dbm=-90.2)),
    ]
    blob = build_wsprdaemon_tar_from_records(
        records,
        rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_T3FD",
        rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = sorted(tf.getnames())
    # Two noise arcnames under wspr/noise/.../<band>/
    noise_arcs = [n for n in names if n.startswith("wspr/noise/")]
    assert len(noise_arcs) == 2
    assert any("/30/" in n and n.endswith("_noise.txt") for n in noise_arcs)
    assert any("/40/" in n and n.endswith("_noise.txt") for n in noise_arcs)
    # Spot arcname still present.
    assert any(n.startswith("wspr/spots/") for n in names)


def test_noise_only_batch_produces_only_noise_tar(tmp_path):
    """A batch with no spot rows (just noise) is valid — produces a
    noise-only tar.  wsprdaemon.org accepts it."""
    records = [_noise_record(_noise_row())]
    blob = build_wsprdaemon_tar_from_records(
        records,
        rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_T3FD",
        rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = tf.getnames()
    assert any(n.startswith("wspr/noise/") for n in names)
    assert not any(n.startswith("wspr/spots/") for n in names)


def test_sqlite_path_requires_receiver_set():
    """If a SqliteSource record arrives but receiver wasn't configured,
    surface the misconfiguration as a permanent failure rather than
    tar-building with a bad arcname."""
    transport = WsprdaemonTarSftp(servers=["gw1"])  # no receiver=
    records = [_record_from_row(_row_v2())]
    batch = RecordBatch(records=tuple(records), cursor_after=b"")
    outcome = transport.ship(batch, _ident())
    # Outcome.permanent_failure() sets kind="permanent"; the cause
    # lives in .reason (not .message).
    assert outcome.kind == "permanent"
    assert "receiver=" in outcome.reason


# ---- Phase 2 PR 5: psk.spots records → ft8/ft4 JSONL trees + routing.json ----


def _psk_row(
    *,
    mode: str = "ft8",
    band: int = 20,
    time: str = "2026-05-18T14:30:15+00:00",
    frequency: int = 14_074_580,
    receiver: str = "KA9Q_RX888",
    tx_call: str = "K1ABC",
    grid: str = "FN42",
    score: int = 50,
    snr_db: int = -12,
    dt: float = 0.27,
    message: str = "AC0G/B1 K1ABC FN42",
    forward_to_pskreporter: bool = True,
    schema_version: int = 2,
) -> dict:
    return {
        "time": time, "mode": mode, "decoder_kind": "jt9",
        "frequency": frequency, "band": band, "receiver": receiver,
        "rx_sign": "AC0G/B1", "rx_loc": "EM38ww",
        "tx_call": tx_call, "grid": grid, "score": score,
        "snr_db": snr_db, "dt": dt, "message": message,
        "host_call": "AC0G/B1", "host_grid": "EM38ww",
        "radiod_id": "my-rx888",
        "processing_version": "psk-recorder/0.6.1+test",
        "forward_to_pskreporter": forward_to_pskreporter,
        "schema_version": schema_version,
    }


def _psk_record(row: dict):
    from datetime import datetime
    return Record(
        table="psk.spots",
        time=datetime.fromisoformat(row["time"].replace("Z", "+00:00")),
        columns=row,
        payload_path=None,
    )


def test_psk_records_emit_jsonl_under_mode_peer_dir():
    """An ft8 row should land at ft8/<RX_SITE>/<RECEIVER>/<BAND>/...jsonl,
    NOT under wspr/. Each mode is a peer of wspr at the tar root."""
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    import json as _j
    records = [_psk_record(_psk_row(mode="ft8", band=20))]
    blob = build_wsprdaemon_tar_from_records(
        records, rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_RX888", rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = tf.getnames()
        ft8_files = [n for n in names if n.startswith("ft8/")]
        assert len(ft8_files) == 1, names
        n = ft8_files[0]
        # RECEIVER segment is the cleaned radiod_id (the per-receiver
        # identity; the uploader-level `receiver` arg is only a fallback
        # when a row has no radiod_id/rx_source — see 80bccdb). _psk_row
        # sets radiod_id="my-rx888"; the production `receiver` column is
        # empty, so radiod_id is what distinguishes bee1/bee2/B4 on wd30.
        assert n.startswith("ft8/AC0G=B1_EM38ww/my-rx888/20/"), n
        assert n.endswith("_ft8.jsonl"), n
        content = tf.extractfile(n).read().decode().splitlines()
    assert len(content) == 1
    parsed = _j.loads(content[0])
    assert parsed["mode"] == "ft8"
    assert parsed["frequency"] == 14_074_580
    assert parsed["forward_to_pskreporter"] is True


def test_psk_records_emit_routing_json_at_root():
    """Routing.json appears at root only when psk records are present."""
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    import json as _j
    records = [_psk_record(_psk_row(forward_to_pskreporter=True))]
    blob = build_wsprdaemon_tar_from_records(
        records, rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_RX888", rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = tf.getnames()
        assert "routing.json" in names
        routing = _j.loads(tf.extractfile("routing.json").read())
    # All flags True → collapse to a single default entry.
    assert routing == {"default": {"forward_to_pskreporter": True}}


def test_no_routing_json_when_no_psk_records():
    """A pure-WSPR tar must not carry routing.json."""
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    records = [_record_from_row(_row_v2())]
    blob = build_wsprdaemon_tar_from_records(
        records, rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_T3FD", rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = tf.getnames()
    assert "routing.json" not in names


def test_psk_records_routing_collapses_when_all_forward_false():
    """Operator on PSK_DELIVERY_MODE=both: every row carries
    forward=False. routing.json must collapse to one default entry,
    not a verbose per-receiver list, so the wire payload stays small."""
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    import json as _j
    records = [_psk_record(_psk_row(forward_to_pskreporter=False))
               for _ in range(3)]
    blob = build_wsprdaemon_tar_from_records(
        records, rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_RX888", rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        routing = _j.loads(tf.extractfile("routing.json").read())
    assert routing == {"default": {"forward_to_pskreporter": False}}


def test_psk_records_routing_emits_per_receiver_overrides_when_mixed():
    """Two receivers (distinct radiod_id) with different forwarding intent
    → default plus the minority as an explicit override.

    The per-receiver key is ``<RX_SITE>/<radiod_id>``: in production the
    psk row's ``receiver`` column is empty and radiod_id carries the
    per-receiver identity (bee1/bee2/B4), so routing.json and the tar
    paths both discriminate on radiod_id (see 80bccdb)."""
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    import json as _j

    def _row(radiod_id, fwd):
        r = _psk_row(forward_to_pskreporter=fwd)
        r["radiod_id"] = radiod_id
        return r

    records = [
        _psk_record(_row("rxA", True)),
        _psk_record(_row("rxA", True)),
        _psk_record(_row("rxB", False)),
    ]
    blob = build_wsprdaemon_tar_from_records(
        records, rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="rxA", rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        routing = _j.loads(tf.extractfile("routing.json").read())
    assert routing["default"]["forward_to_pskreporter"] is True
    assert routing["AC0G=B1_EM38ww/rxB"]["forward_to_pskreporter"] is False
    # rxA matches default → omitted from override map.
    assert "AC0G=B1_EM38ww/rxA" not in routing


def test_mixed_batch_packs_wspr_and_ft8_into_one_tar():
    """A batch with both wspr.spots and psk.spots records must produce
    one tar carrying both mode subtrees + routing.json."""
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    records = [
        _record_from_row(_row_v2()),
        _psk_record(_psk_row(mode="ft8")),
        _psk_record(_psk_row(mode="ft4", time="2026-05-18T14:30:22+00:00")),
    ]
    blob = build_wsprdaemon_tar_from_records(
        records, rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_T3FD", rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = tf.getnames()
    assert any(n.startswith("wspr/spots/") for n in names)
    assert any(n.startswith("ft8/") for n in names)
    assert any(n.startswith("ft4/") for n in names)
    assert "routing.json" in names


# ---- band derivation for psk rows missing 'band' ----


def test_psk_band_derived_from_frequency_when_missing():
    """psk-recorder's ChTailer doesn't set 'band' on rows — the tar
    builder must derive it from `frequency` so the arcname segment is
    the canonical metre-band (20, 40, ...). Regression for the
    Phase 2 producer-side wire-up where band=0 paths were silently
    dropped by the wsprdaemon-server's band_str_to_meters() check.
    """
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    row = _psk_row(mode="ft8", frequency=14_074_580)
    row.pop("band", None)  # producer doesn't set it
    blob = build_wsprdaemon_tar_from_records(
        [_psk_record(row)],
        rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_RX888", rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = tf.getnames()
    ft8_files = [n for n in names if n.startswith("ft8/")]
    assert len(ft8_files) == 1, names
    # 14.074 MHz → 20m. Arcname segment must be "20", not "0".
    assert "/20/" in ft8_files[0], ft8_files[0]


def test_psk_band_zero_when_frequency_outside_ham_bands():
    """Edge case: frequency outside known ham bands → band=0, server
    will warn + skip. We don't want to error in the tar builder.
    """
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    row = _psk_row(mode="ft8", frequency=0)
    row.pop("band", None)
    blob = build_wsprdaemon_tar_from_records(
        [_psk_record(row)],
        rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_RX888", rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = tf.getnames()
    ft8_files = [n for n in names if n.startswith("ft8/")]
    assert len(ft8_files) == 1, names
    assert "/0/" in ft8_files[0], ft8_files[0]


def test_psk_explicit_band_wins_over_derived():
    """If the producer DOES set band explicitly, that value wins."""
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    # 14 MHz would derive to 20m, but producer says 17m.
    row = _psk_row(mode="ft8", frequency=14_074_580, band=17)
    blob = build_wsprdaemon_tar_from_records(
        [_psk_record(row)],
        rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_RX888", rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        names = tf.getnames()
    ft8_files = [n for n in names if n.startswith("ft8/")]
    assert "/17/" in ft8_files[0], ft8_files[0]


# ---- compression knob ----


def test_default_compression_is_bz2():
    """bz2 -9 is the default: smaller tars than zstd (B4-100 benchmark)
    and dependency-free, the operator's chosen trade (size over CPU)."""
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar
    blob = build_wsprdaemon_tar(
        [], root=Path("/tmp"), rx_site="X_Y",
    )
    # First 3 bytes are the bz2 magic (BZh).
    assert blob[:3] == _BZ2_MAGIC


def test_explicit_zstd_still_works():
    """zstd stays selectable for hosts that install the package and
    prefer speed over size."""
    pytest.importorskip("zstandard")
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar
    blob = build_wsprdaemon_tar(
        [], root=Path("/tmp"), rx_site="X_Y",
        compression="zstd", compression_level=9,
    )
    assert blob[:4] == _ZSTD_MAGIC


def test_transport_carries_compression_setting():
    """Constructor-level compression flows into the built tar."""
    from hs_uploader.transports.wsprdaemon import WsprdaemonTarSftp
    t = WsprdaemonTarSftp(servers=["gw1"], compression=COMPRESSION_ZSTD)
    assert t.compression == COMPRESSION_ZSTD
    t_default = WsprdaemonTarSftp(servers=["gw1"])
    assert t_default.compression == COMPRESSION_BZ2


def test_accepts_includes_psk_spots():
    """ACCEPTS must advertise psk.spots so the orchestrator routes the
    psk source to this transport."""
    from hs_uploader.transports.wsprdaemon import WsprdaemonTarSftp, WsprdaemonTarFtp
    assert "psk.spots" in WsprdaemonTarSftp.ACCEPTS
    assert "psk.spots" in WsprdaemonTarFtp.ACCEPTS
    # Schema version 2 = ch_tailer's current write tag.
    assert WsprdaemonTarSftp.ACCEPTS["psk.spots"] == [2]


# ---- station key auto-generation (gap #1: ensure_ssh_key was never called) ----


def test_ftp_bootstrap_autogenerates_key_and_ships_pubkey(tmp_path):
    """A fresh site (no keypair on disk) must generate one so the FTP
    bootstrap ships a real pubkey in client_upload_info.txt — an empty
    ssh_public_key means the gateway can never provision SFTP."""
    root, records = _spool_with_files(tmp_path)
    key = tmp_path / "keys" / "id_ed25519"
    ident = _ident(key=str(key))
    transport = WsprdaemonTarFtp(
        servers=["gw2"],
        spool_root=root,
        ftp_password="x",
        upload_id="AC0G_B1",
    )
    batch = RecordBatch(records=tuple(records), cursor_after=b"")

    captured = {}
    fake_ftp = MagicMock()
    fake_ftp.__enter__ = MagicMock(return_value=fake_ftp)
    fake_ftp.__exit__ = MagicMock(return_value=None)
    fake_ftp.storbinary.side_effect = (
        lambda cmd, fh: captured.__setitem__("bytes", fh.read())
    )

    with patch("ftplib.FTP", lambda timeout=None: fake_ftp):
        outcome = transport.ship(batch, ident)

    assert outcome.kind == "acked"
    # Keypair generated on first use (real ssh-keygen).
    assert key.exists()
    assert (tmp_path / "keys" / "id_ed25519.pub").exists()
    with _open_tar_blob(captured["bytes"]) as tf:
        info = tf.extractfile("client_upload_info.txt").read().decode()
    assert "ssh_public_key=ssh-ed25519 " in info


def test_sftp_upload_autogenerates_key(tmp_path):
    """The SFTP path ensures the key exists before invoking sftp -i."""
    root, records = _spool_with_files(tmp_path)
    key = tmp_path / "keys" / "id_ed25519"
    transport = WsprdaemonTarSftp(
        servers=["gw1"],
        spool_root=root,
        upload_id="AC0G_B1",
    )
    batch = RecordBatch(records=tuple(records), cursor_after=b"")

    captured = {}

    def fake_run(cmd, **kw):
        if cmd[0] == "ssh-keygen":
            # Stand in for real keygen so the global subprocess patch
            # doesn't hide the generation call.
            path = Path(cmd[cmd.index("-f") + 1])
            path.write_text("PRIVATE")
            Path(str(path) + ".pub").write_text("ssh-ed25519 FAKE k")
            return MagicMock(returncode=0)
        captured["cmd"] = cmd
        out = MagicMock()
        out.returncode = 0
        out.stdout = b""
        out.stderr = b""
        return out

    with patch("subprocess.run", side_effect=fake_run):
        outcome = transport.ship(batch, _ident(key=str(key)))

    assert outcome.kind == "acked"
    assert key.exists()
    assert any(str(key) in arg for arg in captured["cmd"])


def test_key_generation_failure_is_nonfatal(tmp_path):
    """Keygen failure (unwritable dir, no ssh-keygen) must not kill the
    pump — the ship proceeds with an empty pubkey as before."""
    root, records = _spool_with_files(tmp_path)

    class BrokenIdent(StationIdentity):
        def ensure_ssh_key(self):
            raise OSError("read-only key dir")

    ident = BrokenIdent(
        call="AC0G/B1", grid="EM38ww",
        ssh_key_file=str(tmp_path / "nope" / "id_ed25519"),
    )
    transport = WsprdaemonTarFtp(
        servers=["gw2"],
        spool_root=root,
        ftp_password="x",
        upload_id="AC0G_B1",
    )
    batch = RecordBatch(records=tuple(records), cursor_after=b"")

    captured = {}
    fake_ftp = MagicMock()
    fake_ftp.__enter__ = MagicMock(return_value=fake_ftp)
    fake_ftp.__exit__ = MagicMock(return_value=None)
    fake_ftp.storbinary.side_effect = (
        lambda cmd, fh: captured.__setitem__("bytes", fh.read())
    )

    with patch("ftplib.FTP", lambda timeout=None: fake_ftp):
        outcome = transport.ship(batch, ident)

    assert outcome.kind == "acked"
    with _open_tar_blob(captured["bytes"]) as tf:
        info = tf.extractfile("client_upload_info.txt").read().decode()
    assert "ssh_public_key=\n" in info


# ---- the station-level wsprnet switch (forward_to_wsprnet) ----
#
# rob's spec: "this would be a single setting that would apply to all spots."
# One station-level switch asks the WD servers to post this station's WSPR
# spots to wsprnet.org on its behalf, so the spots stop being transmitted
# twice.  It is written BOTH into routing.json and into field 33 of every
# extended line, because different server vintages read different ones —
# and they can never disagree, since both come from one argument.


def _tar_members(blob):
    import json as _j
    with _open_tar_blob(blob) as tf:
        names = set(tf.getnames())
        routing = (_j.loads(tf.extractfile("routing.json").read())
                   if "routing.json" in names else None)
        spot_name = next((n for n in names if n.endswith("_wd_spots.txt")), None)
        lines = (tf.extractfile(spot_name).read().decode().splitlines()
                 if spot_name else [])
    return names, routing, lines


def _wspr_tar(**kw):
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    records = [_record_from_row(_row_v2()),
               _record_from_row(_row_v2(callsign="N0STR"))]
    return build_wsprdaemon_tar_from_records(
        records, rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_T3FD", rx_site="AC0G=B1_EM38ww", **kw)


def test_saying_nothing_changes_NOTHING_about_the_tar():
    """⛔ THE INERTNESS PROOF.  Every station in the fleet builds tars through
    this path today.  If adding the switch changed a byte for a station that
    has not opted in, this would be a flag day for 85 sites instead of a
    switch they throw one at a time."""
    names, routing, lines = _tar_members(_wspr_tar())
    assert routing is None and "routing.json" not in names
    assert lines and all(ln.split()[33] == "0" for ln in lines)


def test_on_sets_field_33_on_EVERY_line_and_says_so_in_routing_json():
    names, routing, lines = _tar_members(_wspr_tar(forward_to_wsprnet=True))
    assert routing["default"]["forward_to_wsprnet"] is True
    assert len(lines) == 2
    assert all(ln.split()[33] == "1" for ln in lines)


def test_off_is_EXPLICIT_not_merely_absent():
    """A station that switches proxying off must say so: on the server,
    absent means 'leave field 33 alone', so an off switch that wrote nothing
    would leave the server forwarding spots this station now posts itself —
    and wsprnet would get both."""
    names, routing, lines = _tar_members(_wspr_tar(forward_to_wsprnet=False))
    assert routing["default"]["forward_to_wsprnet"] is False
    assert all(ln.split()[33] == "0" for ln in lines)


def test_routing_json_and_field_33_can_never_disagree():
    for flag in (True, False):
        _n, routing, lines = _tar_members(_wspr_tar(forward_to_wsprnet=flag))
        from_json = routing["default"]["forward_to_wsprnet"]
        from_line = {ln.split()[33] for ln in lines}
        assert from_line == {"1" if from_json else "0"}


def test_a_wspr_only_station_can_still_send_the_switch():
    """⛔ The station most likely to want this has no ft8/ft4 at all.  Gating
    routing.json on psk rows would make the switch unsendable for exactly
    those sites."""
    names, routing, _l = _tar_members(_wspr_tar(forward_to_wsprnet=True))
    assert "routing.json" in names
    assert not [n for n in names if n.startswith("ft8/")]


def test_the_declared_identity_rides_in_routing_json():
    _n, routing, _l = _tar_members(
        _wspr_tar(forward_to_wsprnet=True,
                  wsprnet_reporter=("AC0G", "EM38ww")))
    assert routing["default"]["wsprnet_reporter"] == {"call": "AC0G",
                                                     "grid": "EM38ww"}


def test_an_identity_with_no_call_is_not_written():
    _n, routing, _l = _tar_members(
        _wspr_tar(forward_to_wsprnet=True, wsprnet_reporter=("", "EM38ww")))
    assert "wsprnet_reporter" not in routing["default"]


def test_the_switch_does_not_disturb_the_psk_flags_beside_it():
    from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records
    records = [_psk_record(_psk_row(forward_to_pskreporter=False)),
               _record_from_row(_row_v2())]
    blob = build_wsprdaemon_tar_from_records(
        records, rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_RX888", rx_site="AC0G=B1_EM38ww",
        forward_to_wsprnet=True)
    _n, routing, _l = _tar_members(blob)
    assert routing["default"] == {"forward_to_pskreporter": False,
                                  "forward_to_wsprnet": True}


def test_the_transport_carries_the_switch_to_the_builder():
    """Constructed once per pipeline rebuild; the tar must reflect it."""
    from hs_uploader.transports.wsprdaemon import WsprdaemonTarSftp
    t = WsprdaemonTarSftp(servers=["wd1.example"], receiver="KA9Q_T3FD",
                          forward_to_wsprnet=True,
                          wsprnet_reporter=("AC0G", "EM38ww"))
    assert t.forward_to_wsprnet is True
    batch = RecordBatch(records=[_record_from_row(_row_v2())],
                        cursor_after=b"1")
    class _Id:
        call, grid = "AC0G/B1", "EM38ww"
    _n, routing, lines = _tar_members(t._build_tar(batch, _Id()))
    assert routing["default"]["forward_to_wsprnet"] is True
    assert lines[0].split()[33] == "1"


# ---- cross-repo: the switch the client writes is the one the server reads ----

def test_the_SERVER_reads_back_exactly_what_this_client_wrote():
    """⛔ THE CONTRACT MUST NOT FORK.  routing.json is written here and parsed
    in rrobinett/wsprdaemon-server, with nothing joining the two spellings.
    A key renamed on one side is silent: the station believes it opted in,
    the server sees nothing, and the spots simply never reach wsprnet.

    Skips when no wsprdaemon-server checkout sits beside this repo.
    """
    import sys as _sys, types as _types
    from pathlib import Path as _P
    srv = _P(__file__).resolve().parents[2] / "wsprdaemon-server"
    if not (srv / "wsprdaemon_server.py").exists():
        import pytest
        pytest.skip("no wsprdaemon-server checkout to compare against")
    for _mod in ("clickhouse_connect", "clickhouse_driver"):
        if _mod not in _sys.modules:
            _stub = _types.ModuleType(_mod)
            _stub.Client = object
            _stub.get_client = lambda **kw: None
            _sys.modules[_mod] = _stub
    _sys.path.insert(0, str(srv))
    import wsprdaemon_server as ws

    key = "AC0G=B1_EM38ww/KA9Q_T3FD"   # <RX_SITE>/<RECEIVER>, as the tar files it
    for flag in (True, False):
        _n, routing, lines = _tar_members(
            _wspr_tar(forward_to_wsprnet=flag,
                      wsprnet_reporter=("AC0G", "EM38ww")))
        assert ws._wsprnet_flag(routing, key) is flag
        assert ws._wsprnet_reporter(routing, key) == ("AC0G", "EM38ww")
        # ...and the server's three-valued read of a tar that said nothing.
        _n2, routing2, _l2 = _tar_members(_wspr_tar())
        assert routing2 is None
        assert ws._wsprnet_flag({}, key) is None


def test_the_FTP_BOOTSTRAP_path_carries_the_switch_too():
    """⛔ FTP is the FIRST tar a new station ever sends — the one before the
    gateway holds its pubkey.  A switch dropped only on this path would be
    invisible on every station that has been running a while and silently
    wrong on every station being brought up."""
    import pathlib
    from hs_uploader.transports.wsprdaemon import WsprdaemonTarFtp
    t = WsprdaemonTarFtp(servers=["wd1.example"], receiver="KA9Q_T3FD",
                         forward_to_wsprnet=True,
                         wsprnet_reporter=("AC0G", "EM38ww"))
    batch = RecordBatch(records=[_record_from_row(_row_v2())],
                        cursor_after=b"1")
    import tempfile as _tf
    with _tf.TemporaryDirectory() as td:
        ident = _ident(key=str(pathlib.Path(td) / "id_ed25519"))
        names, routing, lines = _tar_members(t._build_tar(batch, ident))
    assert "client_upload_info.txt" in names      # it IS the bootstrap tar
    assert routing["default"]["forward_to_wsprnet"] is True
    assert routing["default"]["wsprnet_reporter"]["call"] == "AC0G"
    assert lines[0].split()[33] == "1"


# ---- declared PSKReporter identity: merging is asked for, never inferred ----

def test_declaring_NOTHING_leaves_psk_reporter_out_of_routing_json():
    """⛔ The default must be each receiver's OWN identity.  Writing a
    psk_reporter nobody asked for would hand the server a merge decision
    the operator never made."""
    _n, routing, _l = _tar_members(_wspr_tar(forward_to_wsprnet=True))
    assert routing is not None
    assert "psk_reporter" not in routing.get("default", {})


def test_a_declared_psk_identity_reaches_routing_json():
    _n, routing, _l = _tar_members(
        _wspr_tar(psk_reporter=("AC0G", "EM38ww")))
    assert routing["default"]["psk_reporter"] == {"call": "AC0G",
                                                  "grid": "EM38ww"}


def test_a_psk_declaration_with_no_CALL_is_not_written():
    """A grid alone cannot name a reporter; half of one is worse than none."""
    _n, routing, _l = _tar_members(_wspr_tar(psk_reporter=("", "EM38ww")))
    assert routing is None or "psk_reporter" not in routing.get("default", {})


def test_a_psk_declaration_ALONE_still_gets_a_routing_json():
    """A WSPR-only station declaring only a PSK merge must still ship the
    file — otherwise the declaration is unsendable from exactly the kind of
    host that has no ft8/ft4 tree to trigger it."""
    _n, routing, _l = _tar_members(_wspr_tar(psk_reporter=("AC0G", "EM38ww")))
    assert routing is not None


def test_the_SERVER_reads_BACK_the_psk_identity_this_client_wrote():
    """⛔ Second cross-repo contract, same hazard as the wsprnet one: the
    key is spelled in two repos with nothing joining them, and a rename on
    either side silently un-merges (or wrongly merges) a live station."""
    import sys as _sys, types as _types
    from pathlib import Path as _P
    srv = _P(__file__).resolve().parents[2] / "wsprdaemon-server"
    if not (srv / "wsprdaemon_server.py").exists():
        import pytest
        pytest.skip("no wsprdaemon-server checkout to compare against")
    for _mod in ("clickhouse_connect", "clickhouse_driver"):
        if _mod not in _sys.modules:
            _stub = _types.ModuleType(_mod)
            _stub.Client = object
            _stub.get_client = lambda **kw: None
            _sys.modules[_mod] = _stub
    _sys.path.insert(0, str(srv))
    import wsprdaemon_server as ws

    key = "AC0G=B1_EM38ww/KA9Q_T3FD"
    _n, routing, _l = _tar_members(_wspr_tar(psk_reporter=("AC0G", "EM38ww")))
    assert ws._psk_reporter(routing, key) == ("AC0G", "EM38ww")
    # ...and a tar that declared nothing must read as "no opinion", never
    # as a merge.
    assert ws._psk_reporter({}, key) is None


# ---- sigmondb -> chirp/ peer dir, tar_tag names (Task 4) -------------------

from datetime import datetime, timezone  # noqa: E402
from hs_uploader.transports.wsprdaemon import build_wsprdaemon_tar_from_records  # noqa: E402


def _chirp_rec(table, **cols):
    return Record(table=table,
                  time=datetime(2026, 11, 10, 17, 46, tzinfo=timezone.utc),
                  columns=cols)


_CHIRP_RECS = [
    _chirp_rec("sigmondb.arrival", time="2026-11-10T17:46:00Z", tx="a", snr=3),
    _chirp_rec("sigmondb.arrival", time="2026-11-10T17:46:01Z", tx="b", snr=4),
    _chirp_rec("sigmondb.capture", time="2026-11-10T17:46:00Z", n=1),
]


def _chirp_tar(recs):
    return build_wsprdaemon_tar_from_records(
        recs, rx_call="AC0G/B4", rx_grid="EM38ww", receiver="AC0G_B4",
        rx_site="AC0G=B4_EM38ww", compression="bz2")


def _members(blob):
    with _open_tar_blob(blob) as tf:
        return set(tf.getnames())


def test_sigmondb_records_become_chirp_jsonl():
    names = _members(_chirp_tar(_CHIRP_RECS))
    assert {"chirp/AC0G=B4_EM38ww/AC0G_B4/arrival.jsonl",
            "chirp/AC0G=B4_EM38ww/AC0G_B4/capture.jsonl"} <= names
    assert not any(n.startswith(("wsprdaemon/", "wspr/")) for n in names)


def test_station_drift_rows_become_chirp_jsonl():
    # sigmond's daily drift row: wsprdaemon-server's ingest reads the leaf
    # "station_drift" (sigmondb/ingest.py CHIRP_TABLES).
    import json as _j
    rec = _chirp_rec("sigmondb.station_drift", time="2026-11-19T01:02:03Z",
                     reporter_id="AC0G/B4", n_fault=0, schema_version=1)
    blob = _chirp_tar([rec])
    path = "chirp/AC0G=B4_EM38ww/AC0G_B4/station_drift.jsonl"
    assert path in _members(blob)
    with _open_tar_blob(blob) as tf:
        line = tf.extractfile(path).read().decode().splitlines()
    assert len(line) == 1 and _j.loads(line[0])["reporter_id"] == "AC0G/B4"


def test_station_status_becomes_chirp_member():
    # The station status heartbeat rides the tar as chirp/<site>/<receiver>/
    # station_status.jsonl (the leaf must be in sigmondb/ingest.py CHIRP_TABLES).
    rec = _chirp_rec("sigmondb.station_status", time="2026-12-23T12:00:00Z",
                     reporter_id="AC0G/B4")
    names = _members(_chirp_tar([rec]))
    assert any(n.endswith("/station_status.jsonl")
               and n.startswith("chirp/AC0G=B4_EM38ww/") for n in names)


def test_scout_tables_land_under_chirp():
    # The chirp scout's sweep and dwell rows: the leaves must be the names
    # wsprdaemon-server's sigmondb/ingest.py CHIRP_TABLES accepts.
    recs = [_chirp_rec("sigmondb.sweep", time="2026-11-28T12:00:00Z", f_hz=14074000),
            _chirp_rec("sigmondb.scout_dwell", time="2026-11-28T12:00:01Z", f_hz=14074000)]
    names = _members(_chirp_tar(recs))
    assert {"chirp/AC0G=B4_EM38ww/AC0G_B4/sweep.jsonl",
            "chirp/AC0G=B4_EM38ww/AC0G_B4/scout_dwell.jsonl"} <= names
    assert not any(n.startswith(("wsprdaemon/", "wspr/")) for n in names)


def test_hfdl_tables_land_under_chirp():
    # The HFDL probe's rows: the leaves must be the names wsprdaemon-server's
    # sigmondb/ingest.py accepts.
    recs = [_chirp_rec("sigmondb.hfdl_frame", time="2026-11-30T12:00:00Z", f_hz=8957000),
            _chirp_rec("sigmondb.hfdl_heard", time="2026-11-30T12:00:01Z", f_hz=8957000),
            _chirp_rec("sigmondb.hfdl_listen", time="2026-11-30T12:00:00Z", f_hz=8957000)]
    names = _members(_chirp_tar(recs))
    assert {"chirp/AC0G=B4_EM38ww/AC0G_B4/hfdl_frame.jsonl",
            "chirp/AC0G=B4_EM38ww/AC0G_B4/hfdl_heard.jsonl",
            "chirp/AC0G=B4_EM38ww/AC0G_B4/hfdl_listen.jsonl"} <= names
    assert not any(n.startswith(("wsprdaemon/", "wspr/")) for n in names)


def test_hfdl_squitter_lands_under_chirp():
    # hfdl-recorder 402b8ea: one sigmondb.hfdl_squitter row per analysed
    # squitter window; wsprdaemon-server 61a28bd ingests the hfdl_squitter leaf.
    recs = [_chirp_rec("sigmondb.hfdl_squitter", time="2026-12-14T12:00:00Z", f_hz=8957000)]
    names = _members(_chirp_tar(recs))
    assert "chirp/AC0G=B4_EM38ww/AC0G_B4/hfdl_squitter.jsonl" in names
    assert not any(n.startswith(("wsprdaemon/", "wspr/")) for n in names)


def test_chirp_tables_match_the_server_ingest():
    from hs_uploader.transports.wsprdaemon import CHIRP_TABLES
    assert CHIRP_TABLES["sigmondb.station_drift"] == "station_drift"
    server = Path(__file__).resolve().parents[2] / "wsprdaemon-server" / "sigmondb" / "ingest.py"
    if not server.is_file():
        pytest.skip("no wsprdaemon-server checkout beside this one")
    import re as _re
    m = _re.search(r"^CHIRP_TABLES = \(([^)]*)\)", server.read_text(), _re.M)
    leaves = set(_re.findall(r'"([a-z_]+)"', m.group(1)))
    assert set(CHIRP_TABLES.values()) <= leaves


def test_chirp_tar_is_byte_stable_under_record_order():
    assert _chirp_tar(_CHIRP_RECS) == _chirp_tar(list(reversed(_CHIRP_RECS)))


def test_unknown_sigmondb_table_skipped_with_one_warning(caplog):
    recs = [_chirp_rec("sigmondb.weird", a=1), _chirp_rec("sigmondb.weird", a=2),
            _CHIRP_RECS[0]]
    with caplog.at_level("WARNING"):
        names = _members(_chirp_tar(recs))
    assert not any("weird" in n for n in names)
    assert sum("sigmondb.weird" in m for m in caplog.messages) == 1


def test_chirp_row_fault_never_costs_a_spot():
    spot = _record_from_row(_row_v2())
    bad = _chirp_rec("sigmondb.arrival", x=object())   # default=str copes
    names = _members(_chirp_tar([spot, bad]))
    assert any(n.startswith("wsprdaemon/") or n.startswith("wspr/") for n in names)


def _batch_at(iso):
    t = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return RecordBatch(records=[Record(table="x", time=t, columns={"a": 1})],
                       cursor_after=b"")


_ID = StationIdentity(call="AC0G/B4", grid="EM38ww", station_id="S1",
                      ssh_key_file="/nonexistent")


@pytest.mark.parametrize("cls", [WsprdaemonTarSftp, WsprdaemonTarFtp])
def test_same_minute_tars_get_distinct_names(cls):
    b = _batch_at("2026-11-10T17:46:00Z")
    wspr = cls(servers=["gw1"], receiver="AC0G_B4")._tar_name(_ID, b)
    arr = cls(servers=["gw1"], receiver="AC0G_B4", tar_tag="chirp-arrival")
    n1, n2 = arr._tar_name(_ID, b, tar_bytes=b"a"), arr._tar_name(_ID, b, tar_bytes=b"b")
    assert len({wspr, n1, n2}) == 3 and n1.startswith("AC0G_B4_chirp-arrival_261110_1746_")
    assert n1.endswith(".tbz")


def test_spot_tar_name_unchanged_without_tar_tag():
    b = _batch_at("2026-11-10T17:46:00Z")
    for cls in (WsprdaemonTarSftp, WsprdaemonTarFtp):
        t = cls(servers=["gw1"], receiver="AC0G_B4")
        assert t._tar_name(_ID, b) == "AC0G_B4_261110_1746.tbz"
        # tar_bytes must not alter a spot tar's name
        assert t._tar_name(_ID, b, tar_bytes=b"zz") == "AC0G_B4_261110_1746.tbz"


def test_accepts_lists_sigmondb_tables():
    for cls in (WsprdaemonTarSftp, WsprdaemonTarFtp):
        assert cls.ACCEPTS["sigmondb.arrival"] == [1]
        assert cls.ACCEPTS["sigmondb.capture"] == [1]


def test_ship_and_replay_name_by_content_hash():
    import hashlib
    t = WsprdaemonTarSftp(servers=["gw1"], receiver="AC0G_B4", tar_tag="chirp-arrival",
                          compression="bz2")
    batch = RecordBatch(records=_CHIRP_RECS, cursor_after=b"")
    seen = []
    with patch.object(WsprdaemonTarSftp, "_upload_tar",
                      side_effect=lambda b, n, i: seen.append(n) or (Outcome.acked(), "gw1")):
        t.ship(batch, _ID)
        blob = t.serialize_for_retry(batch, _ID)
        t.replay(blob, _ID)
    h = hashlib.sha256(blob).hexdigest()[:8]
    assert len(seen) == 2
    assert seen[0].endswith(f"_{h}.tbz") and seen[1].endswith(f"_{h}.tbz")
    assert seen[0].startswith("AC0G_B4_chirp-arrival_261110_1746_")


def test_chirp_tar_bytes_do_not_depend_on_the_clock():
    with patch("time.time", return_value=1_000_000_000):
        a = _chirp_tar(_CHIRP_RECS)
    with patch("time.time", return_value=1_000_000_999):
        b = _chirp_tar(_CHIRP_RECS)
    assert a == b


@pytest.mark.parametrize("cls", [WsprdaemonTarSftp, WsprdaemonTarFtp])
def test_untagged_ship_of_sigmondb_is_permanent_failure_and_sends_nothing(cls):
    t = cls(servers=["gw1"], receiver="AC0G_B4", compression="bz2")
    batch = RecordBatch(records=_CHIRP_RECS, cursor_after=b"")
    up = "_upload_tar" if cls is WsprdaemonTarSftp else "_upload"
    with patch.object(cls, up) as u, patch.object(cls, "_build_tar") as bt:
        out = t.ship(batch, _ID)
    assert out.kind == "permanent"
    u.assert_not_called()
    bt.assert_not_called()


@pytest.mark.parametrize("cls", [WsprdaemonTarSftp, WsprdaemonTarFtp])
def test_tar_tag_validated_in_constructor(cls):
    assert cls(servers=["g"], tar_tag="chirp").tar_tag == "chirp"
    for bad in ("a/b", "a b", "a_b"):
        with pytest.raises(ValueError, match="tar_tag"):
            cls(servers=["g"], tar_tag=bad)


@pytest.mark.parametrize("cls", [WsprdaemonTarSftp, WsprdaemonTarFtp])
def test_tagged_name_without_bytes_raises(cls):
    t = cls(servers=["g"], tar_tag="chirp")
    with pytest.raises(ValueError):
        t._tar_name(_ID, _batch_at("2026-11-10T17:46:00Z"))


# ---- declared receivers: a transporter names the receivers it carries ------
#
# B2 and KFS-MAIN ship chirp rows for receivers on other machines.  The
# server's sigmondb ingest accepts a row's reporter_id only when it is the
# sender's own or appears in this tar's routing.json default.receivers.

from hs_uploader.transports.wsprdaemon import _build_rx_site  # noqa: E402

_KFS_SITE = _build_rx_site("KFS-MAIN", "EM12ab")
_KFS_ARR = dict(
    time="2026-11-10T17:46:58.461539Z", reporter_id="KFS/OMNI", tx_id="hfdl:4",
    group_key="g", centre_hz=8.9e6, rate_hz_per_s=0.0, delay_ns=12345,
    delay_sigma_ns=None, level_db=-90.0, margin_db=None, half_band_db=None,
    clean_tag="", doppler_hz=None, phase_rate=None, carrier_phase_rad=None,
    s4=None, sigma_phi_rad=None, detector_version="v1", schema_version=1,
    engineering={"delay_basis": "counter"})


def _kfs_tar(recs=None, **kw):
    if recs is None:
        recs = [_chirp_rec("sigmondb.arrival", **_KFS_ARR),
                _chirp_rec("sigmondb.arrival",
                           **dict(_KFS_ARR, reporter_id="KFS/WEST",
                                  time="2026-11-10T17:47:58Z"))]
    return build_wsprdaemon_tar_from_records(
        recs, rx_call="KFS-MAIN", rx_grid="EM12ab", receiver="KFS-MAIN",
        rx_site=_KFS_SITE, compression="bz2", **kw)


def test_declared_receivers_ride_in_routing_json_of_a_chirp_only_tar():
    names, routing, _l = _tar_members(
        _kfs_tar(receivers=["KFS/WEST", "KFS/OMNI"]))
    assert "routing.json" in names
    assert not any(n.startswith(("wspr/", "wsprdaemon/", "ft8/")) for n in names)
    assert routing["default"]["receivers"] == ["KFS/OMNI", "KFS/WEST"]
    # chirp/<RX_SITE> stays the SENDER's site; rows are not filed per row.
    assert {n.split("/")[1] for n in names if n.startswith("chirp/")} == {_KFS_SITE}


def test_declared_receivers_sorted_and_deduplicated():
    a = _kfs_tar(receivers=["KFS/WEST", "KFS/OMNI", "KFS/WEST"])
    b = _kfs_tar(receivers=["KFS/OMNI", "KFS/WEST"])
    _n, routing, _l = _tar_members(a)
    assert routing["default"]["receivers"] == ["KFS/OMNI", "KFS/WEST"]
    # Manifest order must not move the bytes, nor the content-hashed name.
    assert a == b


@pytest.mark.parametrize("unset", [{}, {"receivers": None}, {"receivers": []}])
def test_no_receivers_builds_the_same_tar_as_before(unset):
    """⛔ A station that declares nothing builds byte-identical tars to
    today's: no routing.json on a chirp-only tar, and no new key on a WSPR
    tar's routing.json."""
    blob = _kfs_tar(**unset)
    assert blob == _kfs_tar()
    names, routing, _l = _tar_members(blob)
    assert routing is None and "routing.json" not in names
    _n, r2, _l2 = _tar_members(_wspr_tar(forward_to_wsprnet=True, **unset))
    assert "receivers" not in r2["default"]
    with patch("time.time", return_value=1_000_000_000):
        x = _wspr_tar(forward_to_wsprnet=True, **unset)
        y = _wspr_tar(forward_to_wsprnet=True)
    assert x == y


@pytest.mark.parametrize("cls", [WsprdaemonTarSftp, WsprdaemonTarFtp])
def test_both_legs_carry_receivers_to_the_builder(cls, tmp_path):
    t = cls(servers=["wd1.example"], receiver="KFS-MAIN", compression="bz2",
            receivers=["KFS/OMNI"])
    assert t.receivers == ["KFS/OMNI"]
    batch = RecordBatch(records=[_chirp_rec("sigmondb.arrival", **_KFS_ARR)],
                        cursor_after=b"1")
    ident = _ident(call="KFS-MAIN", grid="EM12ab",
                   key=str(tmp_path / "id_ed25519"))
    _n, routing, _l = _tar_members(t._build_tar(batch, ident))
    assert routing["default"]["receivers"] == ["KFS/OMNI"]


def _server_ws():
    import sys as _sys, types as _types
    from pathlib import Path as _P
    srv = _P(__file__).resolve().parents[2] / "wsprdaemon-server"
    if not (srv / "sigmondb" / "ingest.py").exists() or \
            "declared_receivers" not in (srv / "sigmondb" / "ingest.py").read_text():
        pytest.skip("no wsprdaemon-server checkout with declared receivers")
    for _mod in ("clickhouse_connect", "clickhouse_driver"):
        if _mod not in _sys.modules:
            _stub = _types.ModuleType(_mod)
            _stub.Client = object
            _stub.get_client = lambda **kw: None
            _sys.modules[_mod] = _stub
    if str(srv) not in _sys.path:
        _sys.path.insert(0, str(srv))
    import wsprdaemon_server as ws
    return ws


def test_the_SERVER_accepts_a_receiver_this_builder_declared(tmp_path):
    """⛔ Cross-repo contract: routing.json default.receivers is written here
    and read by wsprdaemon-server's sigmondb ingest.  A rename on either side
    would refuse every transporter's rows, silently from here."""
    ws = _server_ws()

    def _arrivals(blob, name):
        p = tmp_path / f"{name}.tbz"
        p.write_bytes(blob)
        r = ws.extract_and_parse_tbz(p, tmp_path / name, None, None, "chirp")
        return sorted(t[ws_idx] for t in r[5].get("arrival", []))

    from sigmondb import ddl
    ws_idx = ddl.COLUMNS["arrival"].index("reporter_id")
    declared = _kfs_tar(receivers=["KFS/OMNI", "KFS/WEST"])
    assert _arrivals(declared, "declared") == ["KFS/OMNI", "KFS/WEST"]
    # ...and the declaration is what admits them: the same rows, undeclared,
    # are refused.
    assert _arrivals(_kfs_tar(), "undeclared") == []


# ---- sub-Hz frequency (G3ZIL 2026-11-23) ----
#
# wspr-recorder stores the decoder's frequency at full resolution in
# ``frequency_mhz_full`` beside the integer ``frequency_hz`` dedupe key.
# The extended line carries it to 9 decimals (%14.9f), as wsprdaemon
# master 8819afa writes it; a row from before the field (frequency_hz only)
# still renders, at 1 Hz.

def test_extended_line_carries_full_resolution_frequency():
    row = _row_v2(freq_hz=14_097_123)
    row["frequency_mhz_full"] = 14.097123456
    line = _format_extended_line(row, rx_call="AC0G/B1", rx_grid="EM38ww")
    parts = line.split()
    assert len(parts) == 34
    assert parts[5] == "14.097123456"
    # %14.9f: 14 wide, right-aligned, after dt's %5.2f (" 0.27").
    assert " 0.27   14.097123456 VE7SAR" in line


def test_extended_line_old_row_falls_back_to_frequency_hz():
    row = _row_v2(freq_hz=14_097_123)
    assert "frequency_mhz_full" not in row
    line = _format_extended_line(row, rx_call="AC0G/B1", rx_grid="EM38ww")
    parts = line.split()
    assert len(parts) == 34
    assert parts[5] == "14.097123000"
    assert parts[20] == "20"            # band derived from the frequency


def test_extended_line_full_frequency_survives_the_tar(tmp_path):
    """The sink stores payload_json; the tar's line must keep 9 decimals."""
    import json
    row = _row_v2(band="20", freq_hz=14_097_123)
    row["frequency_mhz_full"] = 14.097123456
    row = json.loads(json.dumps(row))       # the payload_json round trip
    blob = build_wsprdaemon_tar_from_records(
        [_record_from_row(row)],
        rx_call="AC0G/B1", rx_grid="EM38ww",
        receiver="KA9Q_T3FD", rx_site="AC0G=B1_EM38ww",
    )
    with _open_tar_blob(blob) as tf:
        spots = [m for m in tf.getmembers() if m.name.endswith("_wd_spots.txt")]
        assert len(spots) == 1
        text = tf.extractfile(spots[0]).read().decode()
    assert text.split()[5] == "14.097123456"


# ---- the send log: name, sha256 and the accepting gateway ----------------


def _fake_run_failing_first(calls):
    def fake_run(cmd, input, capture_output, timeout):
        calls.append(cmd[-1])
        out = MagicMock()
        out.returncode = 1 if cmd[-1].endswith("@gw1") else 0
        out.stdout = b""
        out.stderr = b""
        return out
    return fake_run


def test_acked_ship_carries_name_sha256_server(tmp_path):
    import hashlib
    root, records = _spool_with_files(tmp_path)
    t = WsprdaemonTarSftp(servers=["gw1", "gw2"], spool_root=root,
                          upload_id="X")
    batch = RecordBatch(records=tuple(records), cursor_after=b"")
    sent = {}
    real = t._sftp_put

    def spy(server, tar_path, tar_name, identity):
        if server == "gw2":
            sent["bytes"] = Path(tar_path).read_bytes()
            sent["name"] = tar_name
        return real(server, tar_path, tar_name, identity)

    with patch("subprocess.run", side_effect=_fake_run_failing_first([])), \
            patch.object(t, "_sftp_put", side_effect=spy):
        out = t.ship(batch, _ident())
    assert out.kind == "acked"
    assert out.server == "gw2"
    assert out.artifact == sent["name"]
    assert out.sha256 == hashlib.sha256(sent["bytes"]).hexdigest()
    assert out.n_bytes == len(sent["bytes"])


def test_replay_carries_name_sha256_server():
    import hashlib
    t = WsprdaemonTarSftp(servers=["gw1", "gw2"], upload_id="X")
    blob = b"some tar bytes"
    with patch("subprocess.run", side_effect=_fake_run_failing_first([])):
        out = t.replay(blob, _ident())
    assert out.kind == "acked"
    assert out.server == "gw2"
    assert out.artifact.startswith("X_") and out.artifact.endswith(".tbz")
    assert out.sha256 == hashlib.sha256(blob).hexdigest()
    assert out.n_bytes == len(blob)


def test_failed_upload_carries_no_server():
    t = WsprdaemonTarSftp(servers=["gw1"], upload_id="X")
    out, server = t._upload_tar(b"x", "n.tbz", _ident())
    assert server == "" and out.kind == "retry_later"


def test_ftp_fallback_ack_reads_ftp_host(tmp_path):
    import hashlib
    root, records = _spool_with_files(tmp_path)
    ftp = WsprdaemonTarFtp(servers=["ftp.example"], spool_root=root,
                           ftp_password="s", upload_id="X")
    t = WsprdaemonTarSftp(servers=["gw1"], spool_root=root, upload_id="X",
                          fallback_ftp=ftp)
    batch = RecordBatch(records=tuple(records), cursor_after=b"")
    fake = MagicMock()
    fake.__enter__ = MagicMock(return_value=fake)
    fake.__exit__ = MagicMock(return_value=None)
    got = {}
    fake.storbinary.side_effect = lambda cmd, fh: got.update(
        cmd=cmd, data=fh.read())
    down = MagicMock(returncode=1, stdout=b"refused", stderr=b"")
    with patch("subprocess.run", return_value=down), \
            patch("ftplib.FTP", lambda timeout=None: fake):
        out = t.ship(batch, _ident())
    assert out.kind == "acked"
    assert out.server == "ftp:ftp.example"
    assert out.sha256 == hashlib.sha256(got["data"]).hexdigest()
    assert got["cmd"].endswith("/" + out.artifact)
    assert out.n_bytes == len(got["data"])


# ---- a sigmondb table this build cannot map: hold, never ack ----------------

from unittest.mock import MagicMock  # noqa: E402
import hs_uploader.transports.wsprdaemon as _wsmod  # noqa: E402


def _status_rec():
    return _chirp_rec("sigmondb.station_status", time="2026-12-23T01:00:00Z", v=1)


def _held_transport(**kw):
    t = WsprdaemonTarSftp(servers=["gw1"], receiver="AC0G_B4",
                          tar_tag="chirp-status", **kw)
    t._upload_tar = MagicMock(return_value=(Outcome.acked(), "gw1"))
    return t


def _batch_of(*recs):
    return RecordBatch(records=list(recs), cursor_after=b"9")


def test_ship_holds_a_batch_of_only_unmapped_sigmondb_rows(caplog):
    t = _held_transport()
    with caplog.at_level("WARNING"):
        out = t.ship(_batch_of(_status_rec()), _ID)
    assert out.kind == "retry_later" and out.kind != "acked"
    assert "sigmondb.station_status" in out.reason
    t._upload_tar.assert_not_called()
    msgs = [r.getMessage() for r in caplog.records]
    assert any("no chirp/ mapping for sigmondb.station_status" in m
               and "kept" in m and "skipping" not in m for m in msgs), msgs


def test_ship_holds_a_mixed_batch_whole_and_ships_nothing():
    t = _held_transport()
    mixed = _batch_of(_chirp_rec("sigmondb.arrival", time="2026-12-23T01:00:00Z"),
                      _status_rec())
    out = t.ship(mixed, _ID)
    assert out.kind == "retry_later"
    t._upload_tar.assert_not_called()


def test_ship_holds_before_the_ftp_fallback_too():
    ftp = MagicMock()
    t = _held_transport(fallback_ftp=ftp)
    assert t.ship(_batch_of(_status_rec()), _ID).kind == "retry_later"
    ftp._ship.assert_not_called()


def test_serialize_for_retry_of_an_unmapped_batch_does_not_raise_and_replays_held():
    t = _held_transport()
    blob = t.serialize_for_retry(_batch_of(_status_rec()), _ID)
    assert isinstance(blob, bytes) and blob
    out = t.replay(blob, _ID)
    assert out.kind == "retry_later"          # never acked, never uploaded
    t._upload_tar.assert_not_called()


def test_mapped_only_batch_still_ships():
    t = _held_transport()
    out = t.ship(_batch_of(_chirp_rec("sigmondb.arrival",
                                      time="2026-12-23T01:00:00Z", x=1)), _ID)
    assert out.kind == "acked"
    t._upload_tar.assert_called_once()


def test_malformed_psk_rows_are_still_skipped_and_acked():
    t = _held_transport()
    bad = Record(table="psk.spots", time=datetime(2026, 12, 23, tzinfo=timezone.utc),
                 columns={"mode": "jt65"})
    assert t.ship(_batch_of(bad), _ID).kind == "acked"


def test_orchestrator_keeps_cursor_and_queues_a_hold_for_unmapped_rows(tmp_path):
    from hs_uploader.core import Pipeline, Uploader
    from hs_uploader.watermark.sqlite import SqliteWatermarkStore

    class Src:
        def source_id(self): return "src:status"
        def health(self): return "ok"
        def commit(self, token): pass
        def iter_batches(self, cursor, limit):
            if cursor == b"":
                yield _batch_of(_status_rec())

    wm = SqliteWatermarkStore(tmp_path / "wm.db")
    t = _held_transport()
    pipe = Pipeline(name="chirp-status", source=Src(), transport=t,
                    watermark=wm, identity=_ID)
    up = Uploader([pipe], inline_single=True)
    up.pump()
    assert wm.get_cursor(pipe.source_id(), pipe.dest_id(),
                         t.primary_table()) in (None, b"")
    assert wm.deliverable_count("chirp-status") == 1
    up.pump()                                 # not due yet; nothing re-shipped
    assert wm.deliverable_count("chirp-status") == 1
    t._upload_tar.assert_not_called()


def test_replay_releases_a_hold_once_the_table_is_mapped(monkeypatch):
    t = _held_transport()
    blob = t.serialize_for_retry(_batch_of(_status_rec()), _ID)
    assert t.replay(blob, _ID).kind == "retry_later"
    monkeypatch.setitem(_wsmod.CHIRP_TABLES, "sigmondb.station_status",
                        "station_status")
    out = t.replay(blob, _ID)
    assert out.kind == "permanent"
    assert out.reason == "hold released: sigmondb.station_status now mapped"
    t._upload_tar.assert_not_called()


def test_replay_keeps_a_hold_while_any_named_table_is_unmapped(monkeypatch):
    t = _held_transport()
    blob = t.serialize_for_retry(
        _batch_of(_status_rec(),
                  _chirp_rec("sigmondb.other", time="2026-12-23T01:00:00Z")), _ID)
    monkeypatch.setitem(_wsmod.CHIRP_TABLES, "sigmondb.station_status", "x")
    assert t.replay(blob, _ID).kind == "retry_later"
