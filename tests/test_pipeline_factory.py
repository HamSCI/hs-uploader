"""pipeline_factory + daemon composition — manifest → Pipeline objects."""

from __future__ import annotations

import pytest

from hs_uploader.core import Pipeline
from hs_uploader.pipeline_factory import build_pipelines
from hs_uploader.sources import FileTreeSource
from hs_uploader.sources.sqlite import SqliteSource
from hs_uploader.transports.heartbeat_sftp import HeartbeatSftp
from hs_uploader.transports.pskreporter import PskReporterTcp
from hs_uploader.transports.psws_magnetometer import PswsDatasetSftp
from hs_uploader.transports.wsprdaemon import WsprdaemonTarFtp, WsprdaemonTarSftp
from hs_uploader.transports.wsprnet import WsprNet
from hs_uploader.sources.wspr_cycle import WsprCycleSource
from hs_uploader.watermark.sqlite import SqliteWatermarkStore


def _wm():
    return SqliteWatermarkStore(":memory:")


def _manifest(tmp_path):
    return {
        "identity": {
            "call": "AC0G/S", "grid": "EM38ww",
            "ssh_key_file": "/etc/hs-uploader/keys/id_ed25519",
        },
        "pipeline": [
            {
                "name": "grape-psws",
                "max_records_per_pump": 64,
                "source": {
                    "type": "filetree", "root": str(tmp_path),
                    "patterns": ["OBS*"], "retention": "keep",
                    "match_dirs": True, "table": "grape.dataset",
                },
                "transport": {
                    "type": "psws_dataset", "instrument_id": "367",
                    "table": "grape.dataset",
                },
                "identity": {"station_id": "S000418"},
            },
            {
                "name": "psk-pskreporter",
                "source": {
                    "type": "sqlite", "database": "psk", "table": "spots",
                    "accepted_schema_versions": [2],
                    "extra_where": [["tx_call", "!=", ""]],
                    "start_at": "now", "delete_on_commit": False,
                },
                "transport": {
                    "type": "pskreporter",
                    "decoding_software": "psk-recorder/0.1",
                },
            },
            {
                "name": "wspr-wsprnet",
                "source": {
                    "type": "sqlite", "database": "wspr", "table": "spots",
                    "accepted_schema_versions": [1, 2],
                },
                "transport": {
                    "type": "wsprnet",
                    "api_base_url": "https://wsprnet.org/api/upload/v1",
                },
            },
        ],
    }


def test_builds_all_generic_pipelines(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    pipes = build_pipelines(_manifest(tmp_path), watermark=_wm())
    assert [p.name for p in pipes] == ["grape-psws", "psk-pskreporter", "wspr-wsprnet"]
    assert all(isinstance(p, Pipeline) for p in pipes)


def test_grape_pipeline_shape(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    grape = build_pipelines(_manifest(tmp_path), watermark=_wm())[0]
    assert isinstance(grape.source, FileTreeSource)
    assert grape.source.match_dirs is True
    assert grape.source.retention == FileTreeSource.KEEP
    assert isinstance(grape.transport, PswsDatasetSftp)
    assert grape.transport.primary_table() == "grape.dataset"
    assert grape.transport.instrument_id == "367"
    assert grape.max_records_per_pump == 64
    # base identity + per-pipeline override
    assert grape.identity.call == "AC0G/S"
    assert grape.identity.station_id == "S000418"
    assert grape.identity.ssh_key_file == "/etc/hs-uploader/keys/id_ed25519"


def test_psk_and_wsprnet_shapes(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    pipes = build_pipelines(_manifest(tmp_path), watermark=_wm())
    psk, wspr = pipes[1], pipes[2]
    assert isinstance(psk.source, SqliteSource)
    assert isinstance(psk.transport, PskReporterTcp)
    assert psk.transport.decoding_software == "psk-recorder/0.1"
    assert isinstance(wspr.transport, WsprNet)


def test_a_wsprnet_pipeline_never_retries_sooner_than_120_s(tmp_path, monkeypatch):
    """The floor comes from the transport, so the pipelines.toml that smd
    generates needs no change for it to apply — and other transports keep
    their 1 s first retry."""
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    pipes = build_pipelines(_manifest(tmp_path), watermark=_wm())
    psk, wspr = pipes[1], pipes[2]
    assert wspr.retry.delay_for(0) == WsprNet.RETRY_MIN_DELAY_SEC == 120.0
    assert psk.retry.delay_for(0) == 1.0


def test_all_pipelines_share_one_watermark(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    wm = _wm()
    pipes = build_pipelines(_manifest(tmp_path), watermark=wm)
    assert all(p.watermark is wm for p in pipes)


def test_builder_entries_skipped_by_factory(tmp_path):
    m = {"pipeline": [{"name": "wsprd", "builder": "x.y:z"}]}
    assert build_pipelines(m, watermark=_wm()) == []


def test_unknown_source_type_raises(tmp_path):
    m = {"pipeline": [{"name": "bad", "source": {"type": "nope"},
                       "transport": {"type": "wsprnet"}}]}
    with pytest.raises(ValueError, match="unknown source type"):
        build_pipelines(m, watermark=_wm())


def test_unknown_transport_type_raises(tmp_path):
    m = {"pipeline": [{"name": "bad",
                       "source": {"type": "filetree", "root": str(tmp_path)},
                       "transport": {"type": "nope"}}]}
    with pytest.raises(ValueError, match="unknown transport type"):
        build_pipelines(m, watermark=_wm())


# ---- wspr_cycle source + wsprdaemon_tar transport (Stage 4) --------------


def _wspr_manifest(tmp_path):
    """Sigma's two generic wspr pipelines: cycle-aligned tar to
    wsprdaemon.org (with FTP-fallback bootstrap) + raw rows to wsprnet.org.
    """
    return {
        "identity": {
            "call": "AC0G/S", "grid": "EM38ww", "station_id": "S000418",
            "ssh_key_file": "/etc/hs-uploader/keys/id_ed25519_host",
        },
        "pipeline": [
            {
                "name": "wspr-wsprdaemon",
                "batch_limit": 10000,
                "retry": {"base": 2.0, "cap_sec": 900.0},
                "source": {
                    "type": "wspr_cycle",
                    "db_path": str(tmp_path / "sink.db"),
                    "start_at": "now", "include_psk": True,
                },
                "transport": {
                    "type": "wsprdaemon_tar",
                    "servers": ["gw1.wsprdaemon.org", "gw2.wsprdaemon.org"],
                    "version": "4.0", "receiver": "AC0G_S",
                    "compression": "bz2", "tar_root": "wsprdaemon",
                    "primary_table_name": "wspr.cycle",
                    "ftp_fallback": {
                        "servers": ["gw2.wsprdaemon.org"],
                        "ftp_user": "noisegraphs",
                        "ftp_password": "xahFie6g",
                        "remote_path": "upload",
                    },
                },
            },
            {
                "name": "wspr-wsprnet",
                "batch_limit": 900,
                "source": {
                    "type": "sqlite", "database": "wspr", "table": "spots",
                    "accepted_schema_versions": [1, 2], "start_at": "now",
                    "delete_on_commit": False,
                    "dedup_partition_by": ["time", "callsign", "band"],
                    "dedup_order_by_desc": "snr_db",
                },
                "transport": {
                    "type": "wsprnet",
                    "api_base_url": "https://wsprnet.org/api/upload/v1",
                    "version": "4.0",
                },
            },
        ],
    }


def test_wspr_cycle_source_shape(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    wd = build_pipelines(_wspr_manifest(tmp_path), watermark=_wm())[0]
    assert isinstance(wd.source, WsprCycleSource)
    assert wd.source.include_psk is True
    assert wd.source.start_at == "now"
    assert wd.source.expected_reporters == set()  # single-rx: no merge gate


def test_wsprdaemon_tar_transport_shape(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    wd = build_pipelines(_wspr_manifest(tmp_path), watermark=_wm())[0]
    assert isinstance(wd.transport, WsprdaemonTarSftp)
    assert wd.transport.primary_table() == "wspr.cycle"
    assert wd.transport.receiver == "AC0G_S"
    assert wd.transport.compression == "bz2"
    assert wd.transport.tar_root == "wsprdaemon"
    # FTP fallback wired for first-cycle pubkey bootstrap.
    assert isinstance(wd.transport.fallback_ftp, WsprdaemonTarFtp)
    assert wd.transport.fallback_ftp.servers == ["gw2.wsprdaemon.org"]
    assert wd.transport.fallback_ftp.ftp_user == "noisegraphs"


def test_wsprdaemon_tar_without_ftp_fallback(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _wspr_manifest(tmp_path)
    del m["pipeline"][0]["transport"]["ftp_fallback"]
    wd = build_pipelines(m, watermark=_wm())[0]
    assert wd.transport.fallback_ftp is None


def test_wspr_merge_gate_when_reporters_listed(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _wspr_manifest(tmp_path)
    m["pipeline"][0]["source"]["expected_reporters"] = ["AC0G/B5", "AC0G/B6"]
    m["pipeline"][0]["source"]["backstop_sec"] = 120
    wd = build_pipelines(m, watermark=_wm())[0]
    assert wd.source.expected_reporters == {"AC0G/B5", "AC0G/B6"}
    assert wd.source.backstop_sec == 120


def test_wspr_slot_keys_match_in_process_for_cursor_inheritance(tmp_path, monkeypatch):
    """The factory-built wspr pipelines must produce the SAME watermark
    slot keys (source_id, dest_id, table) as wspr-recorder's in-process
    shim, so the single-host daemon inherits the live cursor on cutover and
    does NOT re-ship the backlog.  These literals are the in-process values
    (see wspr_recorder.hs_uploader_shim): the slot must be independent of
    which SSH key authenticates."""
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    wd, wn = build_pipelines(_wspr_manifest(tmp_path), watermark=_wm())

    def slot(p):
        return (p.source_id(), p.dest_id(), p.transport.primary_table())

    assert slot(wd) == (
        "sqlite:wspr.cycle",
        "wsprdaemon-tar-sftp:gw1.wsprdaemon.org,gw2.wsprdaemon.org",
        "wspr.cycle",
    )
    assert slot(wn) == (
        "sqlite:wspr.spots",
        "wsprnet-async:https://wsprnet.org/api/upload/v1",
        "wspr.spots",
    )


# ---- heartbeat_sftp transport (Task 9) ------------------------------------


def _heartbeat_manifest(tmp_path, **transport_overrides):
    transport = {
        "type": "heartbeat_sftp",
        "host": "drop.hamsci.org",
    }
    transport.update(transport_overrides)
    return {
        "identity": {"call": "AC0G/S", "grid": "EM38ww"},
        "pipeline": [
            {
                "name": "heartbeat",
                "source": {
                    "type": "filetree",
                    "root": str(tmp_path),
                    "patterns": ["*.json"],
                    "table": "station.heartbeat",
                },
                "transport": transport,
            },
        ],
    }


def test_heartbeat_pipeline_builds_full_toml(tmp_path):
    """A full heartbeat pipeline TOML (filetree source + heartbeat_sftp
    transport) builds end to end."""
    pipes = build_pipelines(_heartbeat_manifest(tmp_path), watermark=_wm())
    assert len(pipes) == 1
    p = pipes[0]
    assert isinstance(p, Pipeline)
    assert isinstance(p.source, FileTreeSource)
    assert isinstance(p.transport, HeartbeatSftp)
    assert p.transport.primary_table() == "station.heartbeat"


def test_heartbeat_transport_defaults(tmp_path):
    p = build_pipelines(_heartbeat_manifest(tmp_path), watermark=_wm())[0]
    assert p.transport.host == "drop.hamsci.org"
    assert p.transport.port == 22
    assert p.transport.sftp_user == "hamsci-hb"
    assert p.transport.remote_path == "incoming"


def test_heartbeat_transport_manifest_overrides(tmp_path):
    m = _heartbeat_manifest(
        tmp_path,
        port=2222, sftp_user="hamsci-hb2", remote_path="drop",
        connect_timeout_sec=5,
    )
    p = build_pipelines(m, watermark=_wm())[0]
    assert p.transport.port == 2222
    assert p.transport.sftp_user == "hamsci-hb2"
    assert p.transport.remote_path == "drop"
    assert p.transport.connect_timeout_sec == 5


def test_psws_dataset_trigger_knobs_pass_through(tmp_path, monkeypatch):
    """addMAG magnetometer convention (Bill Engelke 2026-08-24): the four
    transport keys mag-recorder's deploy.toml declares must reach the
    transport unchanged — sigmond's manifest renderer is verbatim, so the
    factory is the only place they could get dropped."""
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _manifest(tmp_path)
    m["pipeline"] = [{
        "name": "mag-psws",
        "source": {
            "type": "filetree", "root": str(tmp_path),
            "patterns": ["*.zip"], "retention": "delete_on_ack",
            "table": "mag.daily_zip",
        },
        "transport": {
            "type": "psws_dataset", "instrument_id": "372",
            "table": "mag.daily_zip", "sftp_user": "S000170",
            "remote_path": "magData", "trigger_path": "",
            "trigger_prefix": "m", "trigger_ts_colons": True,
        },
        "identity": {"station_id": "S000170"},
    }]
    mag = build_pipelines(m, watermark=_wm())[0]
    t = mag.transport
    assert isinstance(t, PswsDatasetSftp)
    assert t.remote_path == "magData"
    assert t.trigger_path == ""
    assert t.trigger_prefix == "m"
    assert t.trigger_ts_colons is True
    # GRAPE pipeline (no knobs) keeps the defaults.
    grape = build_pipelines(_manifest(tmp_path), watermark=_wm())[0].transport
    assert (grape.remote_path, grape.trigger_path, grape.trigger_prefix,
            grape.trigger_ts_colons) == ("", "", "c", False)


# ---- the wsprnet proxy switch, manifest → transport ----------------------
#
# ⚠ A manifest key the factory does not read is SILENT: the station's
# config says it opted in, the tar says nothing, and the spots reach
# wsprnet by neither route — the server is not forwarding them and the
# station has stopped posting them itself.


def test_a_manifest_that_says_nothing_leaves_the_switch_UNSET(tmp_path, monkeypatch):
    """⛔ Absent must stay absent, not become False.  Every station in the
    fleet renders this manifest today; if silence became an explicit
    opt-out, all of them would start shipping one they never configured."""
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    wd = build_pipelines(_wspr_manifest(tmp_path), watermark=_wm())[0]
    assert wd.transport.forward_to_wsprnet is None
    assert wd.transport.wsprnet_reporter is None
    assert wd.transport.fallback_ftp.forward_to_wsprnet is None


def test_the_switch_reaches_BOTH_legs_of_the_tar_transport(tmp_path, monkeypatch):
    """FTP is the bootstrap leg — the first tar a new station sends.  A
    switch carried only on the SFTP leg would be missing on exactly the
    tars nobody is watching yet."""
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _wspr_manifest(tmp_path)
    m["pipeline"][0]["transport"]["forward_to_wsprnet"] = True
    wd = build_pipelines(m, watermark=_wm())[0]
    assert wd.transport.forward_to_wsprnet is True
    assert wd.transport.fallback_ftp.forward_to_wsprnet is True


def test_an_explicit_false_survives_as_false_not_as_absent(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _wspr_manifest(tmp_path)
    m["pipeline"][0]["transport"]["forward_to_wsprnet"] = False
    wd = build_pipelines(m, watermark=_wm())[0]
    assert wd.transport.forward_to_wsprnet is False


def test_the_reporter_identity_crosses_the_manifest_boundary(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _wspr_manifest(tmp_path)
    m["pipeline"][0]["transport"].update(
        forward_to_wsprnet=True,
        wsprnet_reporter_call="AC0G",
        wsprnet_reporter_grid="EM38ww",
    )
    wd = build_pipelines(m, watermark=_wm())[0]
    assert wd.transport.wsprnet_reporter == ("AC0G", "EM38ww")
    assert wd.transport.fallback_ftp.wsprnet_reporter == ("AC0G", "EM38ww")


def test_a_reporter_grid_without_a_call_is_not_an_identity(tmp_path, monkeypatch):
    """A grid alone cannot name a reporter; half an identity must not
    become one."""
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _wspr_manifest(tmp_path)
    m["pipeline"][0]["transport"]["wsprnet_reporter_grid"] = "EM38ww"
    wd = build_pipelines(m, watermark=_wm())[0]
    assert wd.transport.wsprnet_reporter is None


def test_a_manifest_that_says_nothing_declares_NO_psk_identity():
    """⛔ Absent must stay absent.  A psk_reporter invented here would make
    every station in the fleet declare a merge it never configured."""
    from hs_uploader.pipeline_factory import _wsprnet_proxy_kw
    assert "psk_reporter" not in _wsprnet_proxy_kw({})
    assert "psk_reporter" not in _wsprnet_proxy_kw({"psk_reporter_grid": "EM38ww"})


def test_the_psk_identity_keys_are_READ_by_the_factory():
    """⚠ A key the factory does not read is SILENT: the manifest says the
    station declared a merge, the tar says nothing, and the two receivers
    stay separate with nobody reporting an error."""
    from hs_uploader.pipeline_factory import _wsprnet_proxy_kw
    kw = _wsprnet_proxy_kw({"psk_reporter_call": "AC0G",
                            "psk_reporter_grid": "EM38ww"})
    assert kw["psk_reporter"] == ("AC0G", "EM38ww")


def test_the_psk_identity_reaches_BOTH_legs_of_the_tar_transport():
    """⛔ Accepting the argument is not carrying it.  A transport that
    stores `psk_reporter` and never hands it to the tar builder leaves the
    declaration in the station's config and out of the tar — exactly the
    silent half-wiring that made `forward_to_wsprnet` need its own helper.

    FTP matters as much as SFTP: it is the FIRST tar a new station sends,
    so a drop there is wrong only during bring-up, when nobody is looking.
    """
    import pathlib, tempfile
    from hs_uploader.transports.wsprdaemon import (WsprdaemonTarSftp,
                                                   WsprdaemonTarFtp)
    from tests.test_transport_wsprdaemon import (
        _tar_members, _record_from_row, _row_v2, _ident)
    from hs_uploader.sources.base import RecordBatch

    batch = RecordBatch(records=[_record_from_row(_row_v2())],
                        cursor_after=b"1")
    for cls in (WsprdaemonTarSftp, WsprdaemonTarFtp):
        t = cls(servers=["wd1.example"], receiver="KA9Q_T3FD",
                psk_reporter=("AC0G", "EM38ww"))
        with tempfile.TemporaryDirectory() as td:
            ident = _ident(key=str(pathlib.Path(td) / "id_ed25519"))
            _n, routing, _l = _tar_members(t._build_tar(batch, ident))
        assert routing is not None, f"{cls.__name__} shipped no routing.json"
        assert routing["default"]["psk_reporter"] == {
            "call": "AC0G", "grid": "EM38ww"}, cls.__name__


def _sigmondb_manifest(tmp_path, *, tar_tag=None, ftp=True):
    m = _wspr_manifest(tmp_path)
    tr = {
        "type": "wsprdaemon_tar", "servers": ["gw1.wsprdaemon.org"],
        "receiver": "AC0G_S", "primary_table_name": "sigmondb.capture",
    }
    if tar_tag:
        tr["tar_tag"] = tar_tag
    if ftp:
        tr["ftp_fallback"] = {"servers": ["gw2.wsprdaemon.org"]}
    m["pipeline"] = [{
        "name": "chirp-capture", "batch_limit": 1000,
        "source": {"type": "sqlite", "database": "sigmondb", "table": "capture",
                   "accepted_schema_versions": [1], "start_at": "now"},
        "transport": tr,
    }]
    return m


def test_factory_refuses_sigmondb_without_tar_tag(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    with pytest.raises(ValueError, match="tar_tag"):
        build_pipelines(_sigmondb_manifest(tmp_path), watermark=_wm())


def test_factory_puts_tar_tag_on_both_legs(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    p = build_pipelines(_sigmondb_manifest(tmp_path, tar_tag="chirp-capture"),
                        watermark=_wm())[0]
    assert p.transport.tar_tag == "chirp-capture"
    assert p.transport.fallback_ftp.tar_tag == "chirp-capture"


def test_factory_refuses_sigmondb_source_without_tar_tag_or_primary(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _sigmondb_manifest(tmp_path, ftp=False)
    del m["pipeline"][0]["transport"]["primary_table_name"]
    with pytest.raises(ValueError, match="tar_tag"):
        build_pipelines(m, watermark=_wm())


@pytest.mark.parametrize("bad", ["a/b", "a b", "a_b", "A"])
def test_factory_rejects_bad_tar_tag(tmp_path, monkeypatch, bad):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    with pytest.raises(ValueError, match="tar_tag"):
        build_pipelines(_sigmondb_manifest(tmp_path, tar_tag=bad), watermark=_wm())


def test_sender_names_the_shipping_machine(tmp_path, monkeypatch):
    """`sender` is the machine that ships the tars (KFS-MAIN for four
    radiods); `receiver` is its older name and still reads."""
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _wspr_manifest(tmp_path)
    t = m["pipeline"][0]["transport"]
    t["sender"] = t.pop("receiver").replace("AC0G_S", "KFS-MAIN")
    wd = build_pipelines(m, watermark=_wm())[0]
    assert wd.transport.receiver == "KFS-MAIN"


def test_sender_wins_over_receiver(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _wspr_manifest(tmp_path)
    m["pipeline"][0]["transport"]["sender"] = "KFS-MAIN"
    wd = build_pipelines(m, watermark=_wm())[0]
    assert wd.transport.receiver == "KFS-MAIN"


def test_ftp_fallback_takes_sender(tmp_path, monkeypatch):
    """The FTP leg bootstraps a new SFTP login, so it must name the same
    sender; with only `sender` set (sigmond's rendering since sender-key) it
    used to get no receiver and refuse every sigmondb tar (N8UR, 2026-11-14)."""
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _sigmondb_manifest(tmp_path, tar_tag="chirp-capture")
    t = m["pipeline"][0]["transport"]
    t["sender"] = t.pop("receiver").replace("AC0G_S", "N8UR-SIGMOND")
    p = build_pipelines(m, watermark=_wm())[0]
    assert p.transport.fallback_ftp.receiver == "N8UR-SIGMOND"


def test_ftp_fallback_sender_wins_over_receiver(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _wspr_manifest(tmp_path)
    m["pipeline"][0]["transport"]["sender"] = "KFS-MAIN"
    wd = build_pipelines(m, watermark=_wm())[0]
    assert wd.transport.fallback_ftp.receiver == "KFS-MAIN"


# ---- declared receivers (transporters: B2, KFS-MAIN) -----------------------

def test_receivers_reach_both_legs(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _sigmondb_manifest(tmp_path, tar_tag="chirp-capture")
    m["pipeline"][0]["transport"]["receivers"] = ["AC0G/B1A", "AC0G/B1B"]
    p = build_pipelines(m, watermark=_wm())[0]
    assert p.transport.receivers == ["AC0G/B1A", "AC0G/B1B"]
    assert p.transport.fallback_ftp.receivers == ["AC0G/B1A", "AC0G/B1B"]


def test_no_receivers_key_declares_none(tmp_path, monkeypatch):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    p = build_pipelines(_sigmondb_manifest(tmp_path, tar_tag="chirp-capture"),
                        watermark=_wm())[0]
    assert p.transport.receivers == []
    assert p.transport.fallback_ftp.receivers == []


@pytest.mark.parametrize("bad", ["AC0G/B1A", ["AC0G/B1A", ""], ["  "],
                                 [1], [None], {"a": 1}])
def test_bad_receivers_refuse_the_pipeline(tmp_path, monkeypatch, bad):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _sigmondb_manifest(tmp_path, tar_tag="chirp-capture")
    m["pipeline"][0]["transport"]["receivers"] = bad
    with pytest.raises(ValueError, match="receivers"):
        build_pipelines(m, watermark=_wm())


# ---- a sigmondb table this build cannot map: built, logged at ERROR ------------


def _status_manifest(tmp_path, *, database="sigmondb", table="station_status"):
    m = _sigmondb_manifest(tmp_path, tar_tag="chirp-status")
    m["pipeline"][0]["name"] = "chirp-status"
    m["pipeline"][0]["source"]["database"] = database
    m["pipeline"][0]["source"]["table"] = table
    return m


@pytest.mark.parametrize("database,table", [
    ("sigmondb", "station_status"),
    ("sigmondb", "sigmondb.station_status"),
    ("", "sigmondb.station_status"),
    ("SigmonDB", "Station_Status"),
])
def test_factory_builds_unmapped_sigmondb_table_and_logs_error(
        tmp_path, monkeypatch, caplog, database, table):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _status_manifest(tmp_path, database=database, table=table)
    with caplog.at_level("ERROR"):
        pipes = build_pipelines(m, watermark=_wm())
    assert len(pipes) == 1
    msgs = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert any("sigmondb.station_status" in x and "no chirp/ mapping" in x
               and "held" in x and "restarts onto a release" in x
               for x in msgs), msgs


@pytest.mark.parametrize("database,table", [
    ("sigmondb", "station_drift"),
    ("sigmondb", "sigmondb.station_drift"),
])
def test_factory_builds_sigmondb_table_with_chirp_mapping(
        tmp_path, monkeypatch, caplog, database, table):
    monkeypatch.setenv("SIGMOND_SQLITE_PATH", str(tmp_path / "sink.db"))
    m = _status_manifest(tmp_path, database=database, table=table)
    with caplog.at_level("ERROR"):
        assert len(build_pipelines(m, watermark=_wm())) == 1
    assert not [r for r in caplog.records if "no chirp/ mapping" in r.getMessage()]


def test_factory_unmapped_check_ignores_other_transports(tmp_path, monkeypatch):
    from hs_uploader.pipeline_factory import _warn_unmapped_sigmondb
    _warn_unmapped_sigmondb({"database": "sigmondb", "table": "station_status"},
                              {"type": "wsprnet"})
    _warn_unmapped_sigmondb({"database": "wspr", "table": "spots"},
                              {"type": "wsprdaemon_tar"})
