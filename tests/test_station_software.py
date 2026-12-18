"""Spots from a SigMonD station name SigMonD and its release.

Ledger item spot-software-name-sigmond (Michael, 2026-12-18): every spot
reached wsprnet.org and PSKReporter as "WD_4.0".  A SigMonD station now
declares ``SigMonD`` plus the release in /etc/sigmond-appliance/aligned.json
(else the image's /etc/sigmond-appliance/version), and a host with neither
file sends exactly what it sent before.
"""
from __future__ import annotations

import io
import json
import tarfile
from pathlib import Path

import pytest

from hs_uploader import StationIdentity, software
from hs_uploader.core import Record, RecordBatch
from hs_uploader.transports.pskreporter import PskReporterTcp
from hs_uploader.transports.wsprdaemon import _config_bytes, build_wsprdaemon_tar
from hs_uploader.transports.wsprnet import WsprNet


@pytest.fixture
def station(tmp_path, monkeypatch):
    """Point the module at tmp files; returns (aligned, image) paths."""
    aligned = tmp_path / "aligned.json"
    image = tmp_path / "version"
    monkeypatch.setattr(software, "ALIGNED_RECORD", aligned)
    monkeypatch.setattr(software, "IMAGE_VERSION_FILE", image)
    software._cache.clear()
    yield aligned, image
    software._cache.clear()


def _align(path: Path, release: str, candidate: bool = False) -> None:
    doc = {"release": release, "components": {}}
    if candidate:
        doc["candidate"] = True
    path.write_text(json.dumps(doc))


# ---- reading the release ----


def test_aligned_release_is_declared_without_the_v(station):
    aligned, _ = station
    _align(aligned, "v3.99")
    sw = software.station_software()
    assert sw == software.StationSoftware("SigMonD", "3.99")
    assert sw.wsprnet() == "SigMonD_3.99"
    assert sw.pskreporter() == "SigMonD 3.99"


def test_point_release(station):
    aligned, _ = station
    _align(aligned, "v3.95.1")
    assert software.station_software().wsprnet() == "SigMonD_3.95.1"


def test_a_candidate_says_so(station):
    aligned, _ = station
    _align(aligned, "v3.99", candidate=True)
    assert software.station_software().version == "3.99-rc"


def test_aligned_json_wins_over_the_image(station):
    aligned, image = station
    image.write_text("v3.93 2026-11-01\n")
    _align(aligned, "v3.99")
    assert software.station_software().version == "3.99"


def test_never_aligned_image_falls_back_to_its_version_file(station):
    _, image = station
    image.write_text("v3.93 2026-11-01\n")
    assert software.station_software().version == "3.93"


def test_no_files_declares_nothing(station):
    assert software.station_software() is None


@pytest.mark.parametrize("text", ["", "{", "[]", '{"release": ""}',
                                  '{"release": "main"}',
                                  '{"release": "v3.99; rm -rf"}'])
def test_unreadable_or_odd_aligned_record_declares_nothing(station, text):
    aligned, _ = station
    aligned.write_text(text)
    assert software.station_software() is None


def test_a_new_alignment_is_seen_without_a_restart(station):
    aligned, _ = station
    _align(aligned, "v3.98")
    assert software.station_software().version == "3.98"
    _align(aligned, "v3.99.1")   # different size, so the stat changes
    assert software.station_software().version == "3.99.1"


# ---- uploads_config.txt in the wsprdaemon tar ----


def test_config_without_software_is_byte_identical_to_before():
    assert _config_bytes("4.0") == (
        b"CLIENT_VERSION=4.0\n"
        b"UPLOADS_WSPRNET_LINE_FORMAT_VERSION=1\n"
        b"UPLOADS_WSPRDAEMON_SPOT_LINE_FORMAT_VERSION=3\n"
        b"SIGNAL_LEVEL_UPLOAD=yes\n")


def test_config_declares_software_and_keeps_client_version():
    """CLIENT_VERSION stays as it was: a server that predates the
    declaration keeps posting WD_4.0, never a false "WD_3.99"."""
    cfg = _config_bytes("4.0", software.StationSoftware("SigMonD", "3.99"))
    lines = cfg.decode().splitlines()
    assert lines[0] == "CLIENT_VERSION=4.0"
    assert "CLIENT_SOFTWARE=SigMonD" in lines
    assert "CLIENT_SOFTWARE_VERSION=3.99" in lines


def _tar_config(blob: bytes) -> str:
    import bz2
    with tarfile.open(fileobj=io.BytesIO(bz2.decompress(blob)), mode="r:") as tf:
        return tf.extractfile("uploads_config.txt").read().decode()


def _spool(tmp_path: Path) -> tuple[Path, list[Path]]:
    root = tmp_path / "spool"
    f = root / "wsprdaemon" / "spots" / "AC0G=B1_EM38ww" / "HF1" / "20" / \
        "210508_1200_wd_spots.txt"
    f.parent.mkdir(parents=True)
    f.write_text("x\n")
    return root, [f]


def test_tar_from_a_sigmond_station_declares_it(tmp_path, station):
    aligned, _ = station
    _align(aligned, "v3.99")
    root, paths = _spool(tmp_path)
    cfg = _tar_config(build_wsprdaemon_tar(paths, root=root,
                                           rx_site="AC0G=B1_EM38ww"))
    assert "CLIENT_SOFTWARE=SigMonD\n" in cfg
    assert "CLIENT_SOFTWARE_VERSION=3.99\n" in cfg
    assert cfg.startswith("CLIENT_VERSION=4.0\n")


def test_tar_from_any_other_host_is_unchanged(tmp_path, station):
    root, paths = _spool(tmp_path)
    cfg = _tar_config(build_wsprdaemon_tar(paths, root=root,
                                           rx_site="AC0G=B1_EM38ww"))
    assert "CLIENT_SOFTWARE" not in cfg
    assert cfg == _config_bytes("4.0").decode()


# ---- the station-direct paths ----


class _Resp:
    status = 200

    def read(self):
        return b"1 out of 1 spot(s) added"

    def getcode(self):
        return 200

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _wsprnet_version_sent(version_arg: str) -> bytes:
    from tests.test_transport_wsprnet import _spot, _ident
    seen = {}

    def fake_urlopen(req, timeout):
        seen["body"] = req.data
        return _Resp()

    WsprNet(urlopen=fake_urlopen, version=version_arg).ship(
        RecordBatch(records=(_spot(),), cursor_after=b""), _ident())
    body = seen["body"]
    start = body.index(b'name="version"\r\n\r\n') + len(b'name="version"\r\n\r\n')
    return body[start:body.index(b"\r\n", start)]


def test_wsprnet_direct_post_names_sigmond(station):
    aligned, _ = station
    _align(aligned, "v3.99")
    assert _wsprnet_version_sent("4.0") == b"SigMonD_3.99"


def test_wsprnet_direct_post_elsewhere_is_unchanged(station):
    assert _wsprnet_version_sent("4.0") == b"WD_4.0"


def _psk_software_sent(decoding_software: str) -> str:
    t = PskReporterTcp(host="fake.local", decoding_software=decoding_software,
                       socket_factory=lambda h, p, tmo: None)
    return t._receiver_info(StationIdentity(call="K1ABC", grid="FN42aa")
                            ).decoding_software


def test_pskreporter_direct_names_sigmond(station):
    aligned, _ = station
    _align(aligned, "v3.99")
    assert _psk_software_sent("WD_4.0") == "SigMonD 3.99"


def test_pskreporter_direct_elsewhere_is_unchanged(station):
    assert _psk_software_sent("WD_4.0") == "WD_4.0"
    assert _psk_software_sent("meteor-scatter/0.1 (radiod=x)") == \
        "meteor-scatter/0.1 (radiod=x)"


# ---- cross-repo: the declaration this builder writes is what the server reads ----


def test_the_SERVER_reads_back_the_declared_software(tmp_path, station):
    """⛔ The key names live in two repos with nothing joining them.  A
    rename on one side is silent: the station believes it declared SigMonD
    and wsprnet goes on showing WD_4.0.

    Skips when no wsprdaemon-server checkout sits beside this repo.
    """
    import sys as _sys, types as _types
    srv = Path(__file__).resolve().parents[2] / "wsprdaemon-server"
    if not (srv / "wsprdaemon_server.py").exists():
        pytest.skip("no wsprdaemon-server checkout to compare against")
    for _mod in ("clickhouse_connect", "clickhouse_driver"):
        if _mod not in _sys.modules:
            _stub = _types.ModuleType(_mod)
            _stub.Client = object
            _stub.get_client = lambda **kw: None
            _sys.modules[_mod] = _stub
    _sys.path.insert(0, str(srv))
    import wsprdaemon_server as ws

    if not hasattr(ws, "get_client_software"):
        pytest.fail("wsprdaemon-server beside this repo predates "
                    "CLIENT_SOFTWARE (spot-software-name-sigmond)")
    aligned, _ = station
    for sigmond in (True, False):
        if sigmond:
            _align(aligned, "v3.99")
        else:
            aligned.unlink(missing_ok=True)
        software._cache.clear()
        d = tmp_path / f"x{sigmond}"
        d.mkdir()
        (d / "uploads_config.txt").write_text(_config_bytes(
            "4.0", software.station_software()).decode())
        got = ws.get_client_software(d)
        client_version = ws.get_client_version(d)[0]
        stored = ws.declared_spot_version(client_version, got)
        if sigmond:
            assert got == ("SigMonD", "3.99")
            assert stored == "SigMonD_3.99"
        else:
            assert got is None
            assert stored == "4.0"
