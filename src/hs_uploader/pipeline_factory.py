"""Build hs-uploader ``Pipeline`` objects from a declarative manifest.

The host uploader daemon (``hs_uploader.daemon``) runs every outbound pipeline
on a host in one process.  This factory turns a manifest dict (parsed from
``/etc/hs-uploader/pipelines.toml``) into the list of ``Pipeline`` objects,
sharing ONE ``SqliteWatermarkStore`` and a base ``StationIdentity`` (with
per-pipeline identity overrides for call/grid/station_id).

Manifest shape::

    [identity]                 # base identity for every pipeline
    call = "AC0G/S"
    grid = "EM38ww"
    station_id = "S000418"
    ssh_key_file = "/etc/hs-uploader/keys/id_ed25519"

    [[pipeline]]
    name = "grape-psws"
    max_records_per_pump = 64          # optional
    [pipeline.source]   type = "filetree"  root = "..."  patterns = ["OBS*"]
                        retention = "keep" match_dirs = true table = "grape.dataset"
    [pipeline.transport] type = "psws_dataset" instrument_id = "367"
                         host = "pswsnetwork.eng.ua.edu" table = "grape.dataset"
    [pipeline.identity]  station_id = "S000418"   # optional per-pipeline override

Source types: ``sqlite``, ``filetree``, ``wspr_cycle``.  Transport types:
``psws_dataset``, ``pskreporter``, ``wsprnet``, ``wsprdaemon_tar``.

``discard = true`` on a pipeline wraps its transport in
:class:`~hs_uploader.transports.discard.DiscardTransport`: every batch acks
without leaving the host, against the real transport's watermark key.

The cycle-aligned wsprdaemon tar is expressed generically here
(``wspr_cycle`` source + ``wsprdaemon_tar`` transport): every piece is an
hs-uploader class, so the daemon builds it from the manifest with NO import
of any client package.  A ``builder = "module:func"`` entrypoint
(see ``hs_uploader.daemon``) remains available for pipelines whose
construction genuinely needs runtime objects a client owns — but wspr is
not one of them.  For the multi-receiver merge, set
``expected_reporters`` on the ``wspr_cycle`` source.
"""

from __future__ import annotations

import dataclasses
import logging
from pathlib import Path
from typing import Any, Mapping, Optional

from .config import StationIdentity
from .core import Pipeline, RetryPolicy
from .sources import FileSpec, FileTreeSource
from .sources.sqlite import SqliteSource
from .sources.wspr_cycle import WsprCycleSource
from .transports.discard import wrap_if_discard
from .transports.heartbeat_sftp import HeartbeatSftp
from .transports.pskreporter import PskReporterTcp
from .transports.psws_magnetometer import PswsDatasetSftp
from .transports.wsprdaemon import (
    CHIRP_TABLES, WsprdaemonTarFtp, WsprdaemonTarSftp, check_tar_tag)
from .transports.wsprnet import WsprNet
from .watermark.sqlite import SqliteWatermarkStore, default_path

logger = logging.getLogger(__name__)


def _identity(base: Mapping[str, Any], override: Optional[Mapping[str, Any]]) -> StationIdentity:
    merged = dict(base or {})
    if override:
        merged.update({k: v for k, v in override.items() if v is not None})
    ident = StationIdentity()
    for field in ("call", "grid", "station_id", "ssh_key_file", "radiod_id"):
        if merged.get(field):
            setattr(ident, field, str(merged[field]))
    return ident


# ---- source builders --------------------------------------------------------


def _build_source(spec: Mapping[str, Any], *, default_start_at: str = "now",
                  sinks_dir: Optional[Path] = None,
                  marker: Optional[Path] = None):
    stype = str(spec.get("type", "")).strip().lower()
    if stype == "filetree":
        patterns = spec.get("patterns") or [spec.get("pattern", "*")]
        table = str(spec.get("table", "files"))
        retention = (
            FileTreeSource.KEEP
            if str(spec.get("retention", "delete_on_ack")).lower() == "keep"
            else FileTreeSource.DELETE_ON_ACK
        )
        return FileTreeSource(
            root=Path(str(spec["root"])),
            specs=[FileSpec(pattern=str(p), parser=None, table=table) for p in patterns],
            retention=retention,
            match_dirs=bool(spec.get("match_dirs", False)),
            source_id=spec.get("source_id"),
        )
    if stype == "sqlite":
        extra_where = None
        if spec.get("extra_where"):
            # list of [col, op, value] → tuples
            extra_where = [tuple(c) for c in spec["extra_where"]]
        return SqliteSource.from_env(
            database=str(spec["database"]),
            table=str(spec["table"]),
            accepted_schema_versions=list(spec.get("accepted_schema_versions", [1])),
            select_columns=spec.get("select_columns"),
            extra_where=extra_where,
            start_at=spec.get("start_at"),
            delete_on_commit=bool(spec.get("delete_on_commit", True)),
            dedup_partition_by=spec.get("dedup_partition_by"),
            dedup_order_by_desc=spec.get("dedup_order_by_desc"),
            producer=spec.get("producer"),
            radiod_id=spec.get("radiod_id"),
        )
    if stype == "wspr_cycle":
        # Cycle-aligned source over sink.db: one RecordBatch per WSPR
        # 2-min cycle bundling wspr.spots + wspr.noise (+ psk.spots when
        # ``include_psk``), shipped as one tar by ``wsprdaemon_tar``.
        # ``expected_reporters`` (a list of rx_call strings) turns on the
        # event-driven cross-receiver merge gate; absent/empty = single-rx.
        reporters = spec.get("expected_reporters")
        return WsprCycleSource(
            db_path=spec.get("db_path"),  # None: the source asks sink_path()
            start_at=str(spec.get("start_at", default_start_at)),
            expected_reporters=set(reporters) if reporters else None,
            backstop_sec=float(spec.get("backstop_sec", 90.0)),
            include_psk=bool(spec.get("include_psk", False)),
            ship_buffer_sec=int(spec.get("ship_buffer_sec", 0)),
            # The psk rider gate reads the daemon's sinks/ and marker
            # (spec sink-2b-part2 §5); None reads the library's defaults.
            sinks_dir=sinks_dir,
            marker=marker,
        )
    raise ValueError(f"unknown source type: {stype!r}")


# ---- transport builders -----------------------------------------------------


def _build_transport(spec: Mapping[str, Any]):
    ttype = str(spec.get("type", "")).strip().lower()
    if ttype == "psws_dataset":
        kw: dict[str, Any] = dict(
            instrument_id=str(spec["instrument_id"]),
            host=str(spec.get("host", "pswsnetwork.eng.ua.edu")),
            table=str(spec.get("table", "mag.daily_zip")),
            dry_run=bool(spec.get("dry_run", False)),
        )
        if spec.get("sftp_user"):
            kw["sftp_user"] = str(spec["sftp_user"])
        if spec.get("ssh_key_file"):
            kw["ssh_key_file"] = str(spec["ssh_key_file"])
        bw = spec.get("bandwidth_limit_kbps")
        kw["bandwidth_limit_kbps"] = None if bw in (None, 0, "0", "") else int(bw)
        if spec.get("name"):
            kw["name"] = str(spec["name"])
        # Placement + trigger-naming knobs (addMAG magnetometer convention
        # vs GRAPE default) — a cross-repo contract with mag-recorder's
        # deploy.toml block; keep the key names.
        if spec.get("remote_path") is not None:
            kw["remote_path"] = str(spec["remote_path"])
        if spec.get("trigger_path") is not None:
            kw["trigger_path"] = str(spec["trigger_path"])
        if spec.get("trigger_prefix") is not None:
            kw["trigger_prefix"] = str(spec["trigger_prefix"])
        if spec.get("trigger_ts_colons") is not None:
            kw["trigger_ts_colons"] = bool(spec["trigger_ts_colons"])
        return PswsDatasetSftp(**kw)
    if ttype == "pskreporter":
        kw = {}
        for k in ("host", "decoding_software", "antenna", "primary_table", "name"):
            if spec.get(k) is not None:
                kw[k] = str(spec[k])
        if spec.get("port") is not None:
            kw["port"] = int(spec["port"])
        return PskReporterTcp(**kw)
    if ttype == "wsprnet":
        kw = {}
        if spec.get("api_base_url") is not None:
            kw["api_base_url"] = str(spec["api_base_url"])
        if spec.get("version") is not None:
            kw["version"] = str(spec["version"])
        if spec.get("max_spots_per_upload") is not None:
            kw["max_spots_per_upload"] = int(spec["max_spots_per_upload"])
        if spec.get("poll_interval_sec") is not None:
            kw["poll_interval_sec"] = float(spec["poll_interval_sec"])
        if spec.get("name") is not None:
            kw["name"] = str(spec["name"])
        return WsprNet(**kw)
    if ttype == "wsprdaemon_tar":
        # Cycle-aligned tar to wsprdaemon.org via SFTP, with an optional
        # FTP-fallback leg (``[pipeline.transport.ftp_fallback]``) used
        # only when every SFTP server rejects auth — typically first-time
        # bootstrap, where the FTP tar carries ``client_upload_info.txt``
        # so the gateway auto-provisions SFTP for this station's pubkey.
        # Refused here, before either leg is built, so a bad list never
        # half-reaches one leg.
        receivers = _receivers(spec)
        fb = None
        fbspec = spec.get("ftp_fallback")
        if fbspec and (fbspec.get("servers")):
            fb_kw: dict[str, Any] = dict(
                servers=list(fbspec["servers"]),
                ftp_user=str(fbspec.get("ftp_user", "noisegraphs")),
                remote_path=str(fbspec.get("remote_path", "upload")),
            )
            if fbspec.get("ftp_password") is not None:
                fb_kw["ftp_password"] = str(fbspec["ftp_password"])
            if fbspec.get("ftp_password_file"):
                fb_kw["ftp_password_file"] = str(fbspec["ftp_password_file"])
            # Keep the fallback tar's wire format in sync with the SFTP leg.
            for k in ("version", "compression", "tar_root"):
                if spec.get(k) is not None:
                    fb_kw[k] = str(spec[k])
            # The same sender as the SFTP leg: this tar provisions its login.
            fb_sender = spec.get("sender") or spec.get("receiver")
            if fb_sender:
                fb_kw["receiver"] = str(fb_sender)
            # ...and the same declared receivers, or a transporter's
            # bootstrap tar would have its receivers' rows refused.
            if receivers:
                fb_kw["receivers"] = receivers
            # ...including the wsprnet switch.  FTP is the BOOTSTRAP leg,
            # the first tar a new station ever sends; a switch carried
            # only on the SFTP leg would be missing on exactly the tars
            # nobody is watching yet.
            fb_kw.update(_wsprnet_proxy_kw(spec))
            if spec.get("tar_tag"):
                fb_kw["tar_tag"] = check_tar_tag(str(spec["tar_tag"]))
            if spec.get("upload_id"):
                fb_kw["upload_id"] = str(spec["upload_id"])
            fb = WsprdaemonTarFtp(**fb_kw)
        kw = dict(servers=list(spec.get("servers") or []))
        if spec.get("tar_tag"):
            kw["tar_tag"] = check_tar_tag(str(spec["tar_tag"]))
        for k in ("remote_path", "version", "compression", "tar_root", "name"):
            if spec.get(k) is not None:
                kw[k] = str(spec[k])
        if spec.get("sftp_user"):
            kw["sftp_user"] = str(spec["sftp_user"])
        if spec.get("upload_id"):
            kw["upload_id"] = str(spec["upload_id"])
        # ``sender`` names the machine that ships the tars (tar names, and
        # the fallback for a row with no source tags of its own); each row
        # is filed under its own source.  ``receiver`` is the older name for
        # the same key and still reads (sigmond renders ``sender`` once this
        # build advertises the ``sender-key`` feature).
        sender = spec.get("sender") or spec.get("receiver")
        if sender:
            kw["receiver"] = str(sender)
        if receivers:
            kw["receivers"] = receivers
        # WsprCycleSource parks its watermark on "wspr.cycle" so it doesn't
        # collide with the raw-table (wspr.spots) wsprnet pipeline.
        kw["primary_table_name"] = str(spec.get("primary_table_name", "wspr.cycle"))
        # A sigmondb pipeline without tar_tag would name its tar like a
        # spot tar and could overwrite or shadow it at the gateway.
        if kw["primary_table_name"].startswith("sigmondb.") and not kw.get("tar_tag"):
            raise ValueError(
                f"wsprdaemon_tar pipeline for {kw['primary_table_name']} "
                "needs `tar_tag` (its tar must not share a name with a spot tar)")
        kw.update(_wsprnet_proxy_kw(spec))
        return WsprdaemonTarSftp(fallback_ftp=fb, **kw)
    if ttype == "heartbeat_sftp":
        # Manifest keys are a cross-repo contract with sigmond's
        # manifest renderer — implement exactly these, no more.
        kw = dict(host=str(spec["host"]))
        if spec.get("port") is not None:
            kw["port"] = int(spec["port"])
        if spec.get("sftp_user") is not None:
            kw["sftp_user"] = str(spec["sftp_user"])
        if spec.get("remote_path") is not None:
            kw["remote_path"] = str(spec["remote_path"])
        if spec.get("connect_timeout_sec") is not None:
            kw["connect_timeout_sec"] = int(spec["connect_timeout_sec"])
        if spec.get("name") is not None:
            kw["name"] = str(spec["name"])
        return HeartbeatSftp(**kw)
    raise ValueError(f"unknown transport type: {ttype!r}")


def _refuse_untagged_sigmondb(source: Mapping[str, Any],
                              transport: Mapping[str, Any]) -> None:
    """A wsprdaemon_tar transport fed by a sigmondb source needs tar_tag.

    Without it the chirp-only tar takes the spot tar's name for the same
    minute, and the gateway can overwrite or skip one of the two.
    """
    if str(transport.get("type", "")).strip().lower() != "wsprdaemon_tar":
        return
    db = str(source.get("database", "")).strip().lower()
    table = str(source.get("table", "")).strip().lower()
    if (db == "sigmondb" or table.startswith("sigmondb.")) \
            and not transport.get("tar_tag"):
        raise ValueError(
            "wsprdaemon_tar pipeline reading sigmondb needs `tar_tag` "
            "(its tar must not share a name with a spot tar)")


def _sigmondb_table(source: Mapping[str, Any]) -> Optional[str]:
    """The fully qualified sigmondb table a source reads, or None.

    A manifest spells it ``database = "sigmondb"`` with ``table =
    "station_status"``, or ``table = "sigmondb.station_status"``.
    """
    db = str(source.get("database", "")).strip().lower()
    table = str(source.get("table", "")).strip().lower()
    if table.startswith("sigmondb."):
        return table
    if db == "sigmondb" and table:
        return f"sigmondb.{table}"
    return None


def _refuse_unmapped_sigmondb(source: Mapping[str, Any],
                              transport: Mapping[str, Any]) -> None:
    """A wsprdaemon_tar pipeline needs a chirp/ mapping for its sigmondb table.

    This build drops rows of a table that CHIRP_TABLES lacks.  Built anyway,
    the pipeline would ack and lose them.  Refused, its cursor stays put and
    the rows stay queued until the daemon restarts onto a release that maps
    the table.
    """
    if str(transport.get("type", "")).strip().lower() != "wsprdaemon_tar":
        return
    table = _sigmondb_table(source)
    if table is not None and table not in CHIRP_TABLES:
        raise ValueError(
            f"wsprdaemon_tar pipeline reads {table}, but this hs-uploader "
            f"build has no chirp/ mapping for it; restart the daemon onto a "
            f"release that carries it (rows stay queued, cursor untouched)")


def _receivers(spec: Mapping[str, Any]) -> list[str]:
    """The ``receivers`` a transporter declares it carries rows for.

    Manifest key (cross-repo contract with sigmond's renderer): ``receivers``,
    a list of reporter ids such as ``["AC0G/B1A", "AC0G/B1B"]``, on a
    ``wsprdaemon_tar`` transport.  It lands in routing.json
    ``default.receivers``, the list wsprdaemon-server's sigmondb ingest checks
    a chirp row's reporter_id against.  Absent or empty means none: the
    sender then carries only its own reporter, and the tar is unchanged.
    Anything but a list of non-empty strings refuses the pipeline.
    """
    raw = spec.get("receivers")
    if raw is None:
        return []
    if not isinstance(raw, (list, tuple)) or not all(
            isinstance(r, str) and r.strip() for r in raw):
        raise ValueError(
            "wsprdaemon_tar `receivers` must be a list of non-empty "
            f"reporter-id strings, got {raw!r}")
    return [r.strip() for r in raw]


def _wsprnet_proxy_kw(spec: Mapping[str, Any]) -> dict[str, Any]:
    """Manifest keys that ask the WD servers to post our WSPR spots.

    Keys are a cross-repo contract with sigmond's manifest renderer:
    ``forward_to_wsprnet`` (bool), ``wsprnet_reporter_call`` /
    ``wsprnet_reporter_grid``, and ``psk_reporter_call`` /
    ``psk_reporter_grid``.

    ⛔ AN ABSENT KEY MUST STAY ABSENT, not become False.  The switch is
    three-valued end to end: on the server, silence means "leave the
    station's own per-spot field 33 alone".  If this helper turned a
    manifest that says nothing into ``forward_to_wsprnet=False``, every
    station in the fleet would begin shipping an explicit opt-out it
    never configured.

    ⚠ A key the factory does not read is SILENT: the station's config
    says it opted in, the tar says nothing, and the spots reach wsprnet
    by neither route.  That is why this is a named helper with its own
    test rather than two more entries in the allow-list above.
    """
    kw: dict[str, Any] = {}
    if spec.get("forward_to_wsprnet") is not None:
        kw["forward_to_wsprnet"] = bool(spec["forward_to_wsprnet"])
    call = spec.get("wsprnet_reporter_call")
    if call:
        kw["wsprnet_reporter"] = (str(call),
                                  str(spec.get("wsprnet_reporter_grid") or ""))
    # ⛔ psk_reporter_call is declared ONLY to MERGE this receiver with
    # another.  Absent, the server reports the station under its own
    # rx_sign and grid — the identity it uses posting to PSKReporter
    # directly — so saying nothing cannot move anyone's credit or map
    # pin.  Two receivers become one reported station only by declaring
    # the SAME call and grid.
    psk_call = spec.get("psk_reporter_call")
    if psk_call:
        kw["psk_reporter"] = (str(psk_call),
                              str(spec.get("psk_reporter_grid") or ""))
    return kw


def _retry(spec: Optional[Mapping[str, Any]],
           transport: Any = None) -> RetryPolicy:
    """The pipeline's retry policy.

    A transport may declare ``RETRY_MIN_DELAY_SEC``: the shortest safe gap
    before it re-sends (WsprNet: wsprnet.org goes on recording an upload the
    client timed out on).  It applies unless the entry's ``[retry]`` table
    sets ``min_delay_sec`` itself, so the generated pipelines.toml needs no
    change for the floor to take effect.
    """
    floor = float(getattr(transport, "RETRY_MIN_DELAY_SEC", 0.0) or 0.0)
    if not spec:
        return RetryPolicy(min_delay_sec=floor)
    return RetryPolicy.exponential(
        base=float(spec.get("base", 2.0)),
        cap_sec=float(spec.get("cap_sec", 300.0)),
        min_delay_sec=float(spec.get("min_delay_sec", floor)),
    )


def default_start_at(origin: str) -> str:
    """A ``wspr_cycle`` source's ``start_at`` when the entry names none.

    The legacy manifest keeps ``"now"``; a pipeline file defaults to
    ``"beginning"`` (spec sink-2b §3.2), where ``"now"`` is refused outright.
    """
    return "now" if origin == "legacy" else "beginning"


def build_entry(
    entry: Mapping[str, Any],
    *,
    base_identity: Mapping[str, Any],
    watermark: SqliteWatermarkStore,
    origin: str = "legacy",
    index: int = 0,
    sinks_dir: Optional[Path] = None,
    marker: Optional[Path] = None,
) -> Pipeline:
    """Build one generic (``source`` + ``transport``) entry; raise on failure.

    ``sinks_dir`` and ``marker`` reach a ``wspr_cycle`` source's psk rider
    gate; the daemon passes its own, ``None`` keeps the library's defaults.
    """
    name = str(entry.get("name") or f"pipeline-{index}")
    # Before the source opens: a refused entry must leave nothing behind.
    _refuse_unmapped_sigmondb(entry["source"], entry["transport"])
    source = _build_source(entry["source"],
                           default_start_at=default_start_at(origin),
                           sinks_dir=sinks_dir, marker=marker)
    _refuse_untagged_sigmondb(entry["source"], entry["transport"])
    transport = wrap_if_discard(entry, _build_transport(entry["transport"]))
    if hasattr(transport, "delivery_log"):
        transport.delivery_log = watermark
    if hasattr(transport, "delivery_pipeline"):
        transport.delivery_pipeline = name
    identity = _identity(base_identity, entry.get("identity"))
    mrpp = entry.get("max_records_per_pump")
    pipe = Pipeline(
        name=name,
        source=source,
        transport=transport,
        watermark=watermark,
        identity=identity,
        retry=_retry(entry.get("retry"), transport),
        batch_limit=int(entry.get("batch_limit", 1000)),
        max_records_per_pump=None if mrpp is None else int(mrpp),
        client=str(entry.get("client") or ""),
        governed=bool(entry.get("governed", True)),
        origin=origin,
    )
    logger.info("pipeline-factory: built %s (%s → %s)",
                name, type(source).__name__, transport.name)
    return pipe


def build_pipelines(
    manifest: Mapping[str, Any],
    *,
    watermark: Optional[SqliteWatermarkStore] = None,
) -> list[Pipeline]:
    """Construct every ``Pipeline`` declared in ``manifest``.

    Pipelines with a ``source``+``transport`` block are built generically here.
    Pipelines with a ``builder = "module:func"`` are NOT handled here — the
    daemon resolves those via :func:`hs_uploader.daemon.resolve_builder`.
    """
    base_identity = manifest.get("identity", {}) or {}
    wm = watermark or SqliteWatermarkStore(default_path())
    pipelines: list[Pipeline] = []
    for entry in manifest.get("pipeline", []) or []:
        if entry.get("builder"):
            continue  # builder-entrypoint pipelines handled by the daemon
        pipelines.append(build_entry(entry, base_identity=base_identity,
                                     watermark=wm, index=len(pipelines)))
    return pipelines
