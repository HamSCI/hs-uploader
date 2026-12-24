"""wsprdaemon.org transports — SFTP primary, FTP fallback.

Phase 2 (PR 5, 2026-05-18) layout:

  <tar root>/
  ├── uploads_config.txt                                       (sigmond metadata)
  ├── client_upload_info.txt                                   (FTP-bootstrap only)
  ├── routing.json                                             (forwarding flags, declared receivers; only when ft* or a declaration is present)
  ├── wspr/spots/<RX_SITE>/<RECEIVER>/<BAND>/<filename>        (WSPR spots)
  ├── wspr/noise/<RX_SITE>/<RECEIVER>/<BAND>/<filename>        (WSPR noise)
  ├── ft8/<RX_SITE>/<RECEIVER>/<BAND>/<filename>.jsonl         (FT8 spots)
  ├── ft4/<RX_SITE>/<RECEIVER>/<BAND>/<filename>.jsonl         (FT4 spots)
  └── msk144/...                                                (future)

The wsprdaemon-server (Phase 2 PR 1) accepts both this layout and the
legacy ``wsprdaemon/spots/...`` root during transition.

Compression: zstd -9 by default (chosen after a 859 MB B4-100 benchmark
that showed ~14× faster compress and ~47× faster decompress vs bzip2,
with a 25% larger wire size).  Filename suffix stays ``.tbz`` for
discovery-loop compatibility — the server sniffs leading magic bytes.

The transport reads a batch of Records (mix of FileTreeSource records
with ``payload_path`` and SqliteSource records with ``columns``) and
bundles them.  The batch's ``commit_token`` flows through the
orchestrator via the deliverable; the source's ``commit()`` does the
cleanup (no-op when delete_on_commit=False — sigmond's storage trim is
the actual cleanup).
"""

from __future__ import annotations

import dataclasses
import datetime as _dt
import hashlib
import io
import json
import logging
import os
import re
import subprocess
import tarfile
import tempfile
import time
from pathlib import Path
from typing import Iterable, List, Optional, Sequence

from ..core import BatchPolicy, Outcome, RecordBatch
from .. import wspr_modes
from ..software import station_software
from .wsprdaemon_receipts import receipts_dir, reconcile_receipts

logger = logging.getLogger(__name__)


# Per-tar compression.  bz2 -9 is the default: the B4-100 benchmark
# showed it produces meaningfully smaller tars than zstd, and the
# operator prefers minimum wire size over CPU (WSPR upload volume is
# tiny and the extra compress time is irrelevant against the cycle
# cadence).  bz2 is also dependency-free (stdlib), so there's no
# `zstandard` wheel to install on every host.  zstd stays selectable
# via WSPRDAEMON_TAR_COMPRESSION=zstd for hosts that install the
# package and would rather trade size for speed.  The wsprdaemon-server
# sniffs leading magic bytes (not the filename suffix), so flipping
# `compression` mid-stream is safe as long as every active wd{10,20,30}
# is running >= Phase 2 PR 1.
COMPRESSION_ZSTD = "zstd"
COMPRESSION_BZ2  = "bz2"


def _default_known_hosts() -> str:
    """Writable known_hosts path for the SFTP transport.

    The recorder unit runs with ProtectHome=read-only, so the service
    user's ``~/.ssh/known_hosts`` can't be written — sftp's first
    connection to a gateway logs "Failed to add the host to the list of
    known hosts (/home/<user>/.ssh/known_hosts)".  Put known_hosts in
    the uploader's state dir instead (default /var/lib/hs-uploader,
    already a ReadWritePaths in the recorder unit; overridable via
    HS_UPLOADER_STATE_DIR to match the watermark store location).
    """
    base = os.environ.get("HS_UPLOADER_STATE_DIR", "/var/lib/hs-uploader")
    return str(Path(base) / "known_hosts")


# ---------- persistent ssh connection (ControlMaster) ----------
#
# Every sftp this transport runs is today a full TCP connect + key exchange +
# auth + teardown.  A station shipping a WSPR cycle every 2 minutes pays about
# 1,296 of those a day, and across 92 gateway accounts that is ~119,000
# handshakes a day arriving at gw1 -- which is what `MaxStartups 10:30:100`
# throttles.  Holding ONE connection up and running each transfer as a new
# CHANNEL on it takes that to ~10 reconnects a station per day.
#
# ⚠ THIS IS A COST WIN, NOT A LATENCY WIN.  It removes ~0.2-0.5 s of handshake
# per transfer, while the gateway reflector holds every arriving file for
# `min_age_seconds: 10` on a `scan_interval: 5` loop.  That 10-15 s floor
# dominates end-to-end latency and nothing here touches it.  Do not let anyone
# re-argue a cadence on the strength of this change.
#
# The process model is deliberately untouched: still one `sftp` invocation per
# shipment, one Outcome per batch, so retries, watermarks and backlog figures
# behave exactly as before.  A master that dies mid-transfer fails that
# transfer, which returns retry_later -- an existing path, not a new one.
#
# Knobs:
#   HS_UPLOADER_SSH_MULTIPLEX=0        opt out entirely (per host)
#   HS_UPLOADER_SSH_CONTROL_DIR=PATH   where the sockets live
SSH_CONTROL_DIR_DEFAULT = "/run/hs-uploader"
SSH_CONTROL_PERSIST = "10m"
# A hung master is the case worth guarding: ControlMaster=auto already falls
# back to a fresh connection when the socket is DEAD, but a master whose peer
# went away silently would block every transfer behind it until the transfer
# timeout.  Keepalives bound that to ~90 s.
SSH_SERVER_ALIVE_INTERVAL = "30"
SSH_SERVER_ALIVE_COUNT_MAX = "3"
# The receipt fetch is a short read on the daemon's main loop: a dead link
# must show within ~45 s (the same values the PSWS listing session uses).
RECEIPT_SERVER_ALIVE = ("15", "3")
# A unix socket path is capped near 108 bytes (sizeof sun_path), and ssh
# refuses a longer one -- so the directory is short on purpose and the whole
# path is measured before use rather than assumed to fit.
SSH_CONTROL_PATH_MAX = 100
# Used only when the caller knows neither the user nor the hosts yet; the
# real values are measured when they are known.
_SSH_ASSUMED_USER_LEN = 24
_SSH_ASSUMED_HOST_LEN = 32


def _ssh_control_dir() -> Optional[Path]:
    """Directory for ControlMaster sockets, or None to multiplex nothing.

    Returns None when the operator opted out, or when the directory cannot be
    made writable.  Falling back to a plain connection is always correct: the
    multiplexing is an optimisation, and a transport that refused to ship
    because it could not open a socket would trade a cost win for an outage.
    """
    if os.environ.get("HS_UPLOADER_SSH_MULTIPLEX", "1").strip() in ("0", "no", "false"):
        return None
    base = Path(os.environ.get("HS_UPLOADER_SSH_CONTROL_DIR",
                               SSH_CONTROL_DIR_DEFAULT))
    try:
        base.mkdir(parents=True, exist_ok=True)
    except OSError:
        return None
    return base if os.access(base, os.W_OK | os.X_OK) else None


def _ssh_control_path(base: Optional[Path],
                      servers: Sequence[str] = (),
                      user: str = "") -> Optional[str]:
    """``<dir>/cm-%r@%h:%p``, or None if the expansion would not fit.

    ⛔ THE ``%r@%h:%p`` IS LOAD-BEARING, NOT DECORATION.  Without ``%h`` the
    master opened to gw1 is reused when the transport fails over to gw2, and
    the failover then silently delivers every tar to the gateway that was
    already failing -- while reporting success, because the put succeeds.

    ssh REFUSES a ControlPath whose expansion overruns ``sun_path`` rather
    than falling back, so a path that will not fit must be declined here, in
    favour of plain connections.  The expansion is measured against the hosts
    and user this transport actually uses, not guessed: the longest server
    name in ``servers`` and ``user``, with generous defaults when the caller
    knows neither yet (the real user arrives with the identity, at ship time).
    """
    if base is None:
        return None
    longest_host = max((len(h) for h in servers), default=_SSH_ASSUMED_HOST_LEN)
    longest_user = len(user) or _SSH_ASSUMED_USER_LEN
    expanded = (len(str(base / "cm-")) + longest_user + 1 + longest_host
                + 1 + len("65535"))
    return str(base / "cm-%r@%h:%p") if expanded <= SSH_CONTROL_PATH_MAX else None


# Phase 2 PR 5 also flipped the tar root from `wsprdaemon/` to `wspr/`
# (modes as peers, not WSPR-specific service nesting). The
# wsprdaemon-server PR accepts BOTH roots on the read side — but only
# AFTER the wd{10,20,30} processes have been restarted with the new
# code. Producers shipping to a wd still running the old daemon must
# stay on `wsprdaemon/` or the daemon silently drops the spots
# (its `spots_root.exists()` check returns False on `wspr/spots/...`).
#
# Knob: `WSPRDAEMON_TAR_ROOT=wspr` (new, default) or `wsprdaemon` (legacy).
TAR_ROOT_NEW    = "wspr"
TAR_ROOT_LEGACY = "wsprdaemon"

# Peer directory for sigmondb rows (HFDL arrivals/captures today, CODAR
# later): chirp/<rx_site>/<receiver>/<table>.jsonl.  A chirp tar NEVER
# carries spots; see WsprdaemonTarSftp._tar_name for why.
CHIRP_SUBDIR = "chirp"
_TAR_TAG_RE = re.compile(r"^[a-z0-9-]+$")


def check_tar_tag(tag: Optional[str]) -> Optional[str]:
    """tar_tag goes into a remote file name: lowercase letters, digits, '-'."""
    if tag and not _TAR_TAG_RE.match(tag):
        raise ValueError(
            f"tar_tag {tag!r} must match [a-z0-9-]+ (it names a remote file)")
    return tag or None


def _has_sigmondb(batch: RecordBatch) -> bool:
    return any(str(getattr(r, "table", "") or "").startswith("sigmondb.")
               for r in batch.records)


def _unmapped_tables(batch: RecordBatch) -> list[str]:
    """Sigmondb tables in ``batch`` that CHIRP_TABLES has no leaf for."""
    return sorted({str(getattr(r, "table", "") or "") for r in batch.records
                   if str(getattr(r, "table", "") or "").startswith("sigmondb.")
                   and str(getattr(r, "table", "")) not in CHIRP_TABLES})


# What a held batch queues in place of a tar.  A hold must keep its rows
# recoverable, and no tar can: the rows of an unmapped table have no leaf to
# ride in.  So the pipeline answers ``retry_later``, which leaves the cursor
# where it was, and the queued blob is this marker.  ``replay`` recognises
# it and answers ``retry_later`` again without uploading, so a replay never
# acks and never advances the cursor.  When the retries run out the marker
# goes to dead-letter, the cursor still stands, and the next pump reads the
# same rows again: a build that maps the table ships them then.  Until a
# restart onto such a build, that cycle leaves one marker in dead-letter per
# hold (about 25-30 min); accepted.  After the restart, ``replay`` releases a
# queued marker at once (see there).
_HOLD_MAGIC = b"HSU-HOLD-UNMAPPED-SIGMONDB\n"


_UNTAGGED_MSG = ("sigmondb rows on a transport without tar_tag: the tar "
                 "would be named like a spot tar; refusing to build or send")


# sigmondb table -> chirp/<site>/<receiver>/<leaf>.jsonl; the leaf must be a
# name wsprdaemon-server's sigmondb/ingest.py CHIRP_TABLES accepts.  The
# chirp scout's sweep and scout_dwell rows ride the same tar, as do the HFDL
# probe's hfdl_frame, hfdl_heard and hfdl_listen rows and hfdl-recorder's
# hfdl_squitter rows (one per analysed squitter window).
CHIRP_TABLES = {"sigmondb.arrival": "arrival", "sigmondb.capture": "capture",
                "sigmondb.station_drift": "station_drift",
                "sigmondb.sweep": "sweep",
                "sigmondb.scout_dwell": "scout_dwell",
                "sigmondb.hfdl_frame": "hfdl_frame",
                "sigmondb.hfdl_heard": "hfdl_heard",
                "sigmondb.hfdl_listen": "hfdl_listen",
                "sigmondb.hfdl_squitter": "hfdl_squitter",
                "sigmondb.station_status": "station_status"}

# wsprdaemon.org's shared FTP-fallback bootstrap credential — the same
# `noisegraphs` account every wsprdaemon client uses to ship its first tar
# (carrying client_upload_info.txt) so the gateway can auto-provision SFTP.
# It is NOT a per-site secret; it is baked into the wsprdaemon client too.
# Pairing it with the `ftp_user="noisegraphs"` default means a manifest can
# omit ftp_password entirely (matching the PER-SITE-SETUP / pipelines.toml
# docs), and the FTP bootstrap still authenticates.
FTP_BOOTSTRAP_USER     = "noisegraphs"
FTP_BOOTSTRAP_PASSWORD = "xahFie6g"


def _compress_tar_bytes(raw: bytes, *, compression: str, level: int) -> bytes:
    """Compress an in-memory uncompressed tar.

    `compression` selects the codec; `level` is the codec-specific
    quality (1..22 for zstd, 1..9 for bz2). On import failure for
    zstd we fall back to bz2 with a one-shot warning — running
    without a producer ever blocking on a missing package is more
    important than the marginal wire-size win.
    """
    if compression == COMPRESSION_ZSTD:
        try:
            import zstandard
        except ImportError:
            logger.warning(
                "wsprdaemon-tar: `zstandard` not installed, "
                "falling back to bz2 -9 for this tar",
            )
            compression = COMPRESSION_BZ2
            level = 9
        else:
            return zstandard.ZstdCompressor(level=level).compress(raw)
    # bz2 path (default 9 — only choice that was production-tested
    # before PR 5).
    import bz2
    return bz2.compress(raw, compresslevel=max(1, min(9, level)))


_NOISE_TS_RE = re.compile(
    r"(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})\d{2}_noise\.txt$"
)

_HOST_KEY_ERR = re.compile(
    r"REMOTE HOST IDENTIFICATION HAS CHANGED|"
    r"Host key verification failed|"
    r"host key.*has changed",
    re.I,
)


def _build_rx_site(call: str, grid: str) -> str:
    """``AC0G/B1`` + ``EM38ww`` → ``AC0G=B1_EM38ww``  (matches wd-upload)."""
    base = call.replace("/", "=")
    return f"{base}_{grid}" if grid else base


def _config_bytes(version: str = "4.0", software=None) -> bytes:
    """uploads_config.txt.

    ``software`` (a :class:`hs_uploader.software.StationSoftware`, or None)
    adds ``CLIENT_SOFTWARE`` and ``CLIENT_SOFTWARE_VERSION``: a SigMonD
    station's declaration of what made its spots, which wsprdaemon-server
    passes on to wsprnet.org and PSKReporter.  ``CLIENT_VERSION`` stays
    as it was, so a server that predates the declaration keeps posting
    ``WD_<CLIENT_VERSION>`` rather than a false ``WD_3.99``; with no
    software the file is byte-identical to before.
    """
    lines = [
        f"CLIENT_VERSION={version}",
        "UPLOADS_WSPRNET_LINE_FORMAT_VERSION=1",
        "UPLOADS_WSPRDAEMON_SPOT_LINE_FORMAT_VERSION=3",
        "SIGNAL_LEVEL_UPLOAD=yes",
    ]
    if software is not None:
        lines += [f"CLIENT_SOFTWARE={software.name}",
                  f"CLIENT_SOFTWARE_VERSION={software.version}"]
    return "\n".join(lines).encode() + b"\n"


def _ensure_identity_key(identity) -> None:
    """Auto-generate the station SSH keypair on first use.

    The design intent ("auto-generate + share across clients on a
    station", StationIdentity.ensure_ssh_key) was never wired in: a
    fresh site shipped an EMPTY ssh_public_key in
    client_upload_info.txt and could never self-provision SFTP.
    Failure is non-fatal — keygen needs a writable key directory, and
    a host without one degrades to the previous behaviour (empty
    pubkey / SFTP auth failure → FTP fallback keeps retrying).
    """
    ensure = getattr(identity, "ensure_ssh_key", None)
    if ensure is None:
        return
    try:
        ensure()
    except Exception as exc:
        logger.warning(
            "station ssh key auto-generation failed (%s) — "
            "continuing without a key", exc,
        )


def _sent(outcome: Outcome, data: bytes, name: str, server: str) -> Outcome:
    """Attach the send log's facts to an accepted upload: the name, the
    size, the sha256 of exactly the bytes sent, and who accepted them."""
    return dataclasses.replace(
        outcome, n_bytes=len(data), artifact=name,
        sha256=hashlib.sha256(data).hexdigest(), server=server,
    )


def _utcnow() -> _dt.datetime:
    """The send clock (patched in tests)."""
    return _dt.datetime.now(_dt.timezone.utc)


class _ReceiptsMixin:
    """Send records and gateway-receipt reconcile, shared by both legs.

    ``build_entry`` sets ``delivery_log`` (the watermark store) and
    ``delivery_pipeline``.  Below store version 5 nothing is recorded,
    so a station whose gateway publishes no receipts ships as before.
    """

    delivery_log = None
    delivery_pipeline: Optional[str] = None
    last_reconcile_error: str = ""

    def _record_send(self, outcome: Outcome, *,
                     remote_path: Optional[str] = None) -> None:
        log = self.delivery_log
        if (log is None or not outcome.succeeded or not outcome.sha256
                or not getattr(log, "supports_receipts", False)):
            return
        path = self.remote_path if remote_path is None else remote_path
        try:
            log.record_delivery(
                pipeline=self.delivery_pipeline or self.name,
                dataset=outcome.artifact,
                dest_id=outcome.server,
                files=[(f"{path}/{outcome.artifact}", outcome.n_bytes)],
                sent_at=_utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
                verdict="sent",
                sha256=outcome.sha256,
            )
        except Exception:  # a log failure must not fail a send
            logger.warning("%s: could not record delivery of %s",
                           type(self).__name__, outcome.artifact,
                           exc_info=True)

    def _fetch_for(self, dest_id: str, days: list[str], identity):
        return self.fetch_receipts(dest_id, days, identity)

    def reconcile(
        self, identity, *, days: int = 7,
        now: Optional[_dt.datetime] = None,
    ) -> Optional[list[tuple[str, str]]]:
        """Judge the last ``days`` days of sends against gateway receipts.

        Returns [] with no store (or one below version 5) or no sends;
        None when every gateway's fetch failed, with the diagnosis in
        ``last_reconcile_error``.  Sends nothing.
        """
        self.last_reconcile_error = ""
        self._fetch_errors: list[str] = []
        got = reconcile_receipts(
            self.delivery_log, self.delivery_pipeline or self.name,
            lambda dest, ds: self._fetch_for(dest, ds, identity),
            days=days, now=now,
        )
        if got is None:
            self.last_reconcile_error = (
                "; ".join(self._fetch_errors)
                or "receipt fetch failed on every gateway")
            logger.warning("%s: reconcile: %s", type(self).__name__,
                           self.last_reconcile_error)
        return got

    def _fetch_failed(self, why: str) -> None:
        errs = getattr(self, "_fetch_errors", None)
        if errs is not None:
            errs.append(why)


def _client_info_bytes(reporter_id: str, ssh_pubkey: str) -> bytes:
    lines = [
        f"reporter_id={reporter_id}",
        f"ssh_public_key={ssh_pubkey}",
    ]
    return "\n".join(lines).encode() + b"\n"


def _tar_add_bytes(tf: tarfile.TarFile, arcname: str, data: bytes,
                   mtime: Optional[int] = None) -> None:
    ti = tarfile.TarInfo(name=arcname)
    ti.size = len(data)
    ti.mtime = int(time.time()) if mtime is None else mtime
    tf.addfile(ti, io.BytesIO(data))


def _arcname_for(path: Path, root: Path, rx_site: str,
                 *, tar_root: str = TAR_ROOT_NEW) -> str:
    """Map a queued file's path under ``root`` to the canonical
    server-expected arcname under the Phase 2 layout.

    `tar_root` selects which top-level dir name is used:
      * "wspr"       (Phase 2 default) — modes as peers at the tar root.
      * "wsprdaemon" (legacy)          — for shipping to a wd* whose
        wsprdaemon-server process hasn't picked up the dual-root patch
        yet.  Both produce server-identical content; only the leading
        path component differs.
    """
    try:
        rel = path.relative_to(root)
    except ValueError:
        return f"{tar_root}/{path.name}"
    parts = rel.parts
    is_noise = path.name.endswith("_noise.txt")

    if is_noise and len(parts) >= 4:
        receiver, band = parts[0], parts[1]
        m = _NOISE_TS_RE.search(path.name)
        if m:
            ts_name = (
                f"{m.group(1)[2:]}{m.group(2)}{m.group(3)}_"
                f"{m.group(4)}{m.group(5)}_noise.txt"
            )
        else:
            ts_name = path.name
        return f"{tar_root}/noise/{rx_site}/{receiver}/{band}/{ts_name}"

    if not is_noise and len(parts) >= 3:
        receiver, band = parts[0], parts[1]
        return f"{tar_root}/spots/{rx_site}/{receiver}/{band}/{path.name}"

    return f"{tar_root}/{rel.as_posix()}"


def build_wsprdaemon_tar(
    paths: Iterable[Path],
    *,
    root: Path,
    rx_site: str,
    version: str = "4.0",
    client_info: Optional[tuple[str, str]] = None,
    compression: str = COMPRESSION_BZ2,
    compression_level: int = 9,
    tar_root: str = TAR_ROOT_NEW,
) -> bytes:
    """Return an in-memory compressed tar of the Phase 2 wsprdaemon shape.

    ``client_info`` is ``(reporter_id, ssh_pubkey)`` when included
    (FTP-fallback path so the gateway can provision SFTP for the
    reporter); ``None`` otherwise (SFTP-primary path uses the SSH key
    as identity).

    Metadata files (uploads_config.txt, client_upload_info.txt) live at
    the tar root — they describe the SHIPMENT, not a single mode.
    """
    raw_buf = io.BytesIO()
    with tarfile.open(fileobj=raw_buf, mode="w:") as tf:
        _tar_add_bytes(tf, "uploads_config.txt",
                       _config_bytes(version, station_software()))
        if client_info is not None:
            reporter_id, pubkey = client_info
            _tar_add_bytes(
                tf, "client_upload_info.txt",
                _client_info_bytes(reporter_id, pubkey),
            )
        for path in paths:
            arcname = _arcname_for(path, root=root, rx_site=rx_site,
                                    tar_root=tar_root)
            try:
                tf.add(str(path), arcname=arcname, recursive=False)
            except OSError as exc:
                logger.warning("wsprdaemon-tar: cannot add %s: %s", path, exc)
    return _compress_tar_bytes(
        raw_buf.getvalue(),
        compression=compression, level=compression_level,
    )


# ---------- SqliteSource path (records carrying columns dict) ----------
#
# When the wsprdaemon pipeline is fed by SqliteSource (sink.db
# pending_uploads / wspr.spots), records don't have on-disk
# payload_path values — they have `columns` dicts.  These two helpers
# reconstruct the wsprdaemon.org wire-format files in memory from the
# row payloads, group them per (band, mode, cycle), and pack the tar
# with the same wsprdaemon/{spots}/<rx_site>/<receiver>/<band>/
# layout the file-source path uses.
#
# Noise files (wsprdaemon/noise/...) are NOT emitted by this path yet
# — wspr-recorder Pipeline v2 doesn't persist NoiseData to sink.db.
# Adding the noise table + computing rms/fft noise in-process is a
# parallel work item; wsprdaemon.org accepts a tar with only spots.


# The frequency is %14.9f MHz, as wsprdaemon master (8819afa) writes it:
# ubersdr's `wsprd -F` / `jt9 --fine-freq` measure it to 0.001 Hz, and
# wsprdaemon-server reads the column with float(), whatever its width.
_W_EXT_FMT = (
    "%6s %4s %5.2f %6.2f %5.2f %14.9f %-14s %-6s "
    "%2d %2d %4d %4d %4d %4d %2d %3d %3d %2d "
    "%6.1f %6.1f %4d %6s %12s "
    "%5d %6.1f %6.1f %6.1f %6.1f %6.1f %6.1f %6.1f %6.1f "
    "%4d %4d"
)
# Noise line format — v1's `_compute_noise_line` writes 15 fields:
#   pre[Pk RMS RMSpk RMStr] tx[Pk RMS RMSpk RMStr] post[Pk RMS RMSpk RMStr]
#   rms_noise fft_noise overloads
# The first 12 (sox-derived) fields are not stored in sink.db (only the
# calibrated rms/fft/overloads survive); we emit 0.00 for them so the
# wire format stays 15-field-wide and wsprdaemon-server's parser
# (which keys off fields 13-15) sees what it expects.
_NOISE_FMT = (
    "%5.2f %5.2f %5.2f %5.2f "      # pre
    "%5.2f %5.2f %5.2f %5.2f "      # tx
    "%5.2f %5.2f %5.2f %5.2f "      # post
    "%5.2f %5.2f %d"                # rms_noise fft_noise overloads
)

_ABSENT = -999.0       # wd-extend-spots sentinel for missing geodesy


def _loc_to_lat_lon(locator: str) -> tuple[float, float]:
    """Maidenhead 4- or 6-char locator → (lat, lon) degrees.  Port of
    wsprdaemon-client/bin/wd-extend-spots._loc_to_lat_lon."""
    d = list(locator.strip())
    lat = ((ord(d[1]) - 65) * 10) + (ord(d[3]) - 48) + 0.5 - 90.0
    lon = ((ord(d[0]) - 65) * 20) + ((ord(d[2]) - 48) * 2) + 1.0 - 180.0
    if len(locator.strip()) == 6:
        base = 96 if ord(d[4]) > 88 else 64
        lat = lat - 0.5 + (ord(d[5]) - base) / 24.0 - 1.0 / 48.0
        lon = lon - 1.0 + (ord(d[4]) - base) / 12.0 - 1.0 / 24.0
    return lat, lon


def _freq_to_band(freq_mhz: float) -> int:
    """Map MHz to wsprdaemon's integer-meters band id (e.g. 14 → 20)."""
    freq10 = int(10 * freq_mhz)
    return {
        1: 2200, 4: 630, 18: 160, 35: 80, 52: 60, 53: 60,
        70: 40, 101: 30, 140: 20, 181: 17, 210: 15, 249: 12,
        281: 10, 502: 6, 700: 4, 1444: 2, 4323: 70, 12965: 23,
    }.get(freq10, 9999)


def _derive_geo(tx_grid: str, rx_grid: str, freq_mhz: float) -> tuple:
    """Returns (band, km, rx_az, rx_lat, rx_lon, tx_az, tx_lat, tx_lon,
    v_lat, v_lon).  Port of wd-extend-spots._derive_geo."""
    import math
    band = _freq_to_band(freq_mhz)
    if not tx_grid or tx_grid.lower() == "none" or len(tx_grid.strip()) < 4:
        return (band,) + (_ABSENT,) * 9
    try:
        tx_lat, tx_lon = _loc_to_lat_lon(tx_grid)
        rx_lat, rx_lon = _loc_to_lat_lon(rx_grid)
    except Exception:
        return (band,) + (_ABSENT,) * 9
    phi_tx = math.radians(tx_lat)
    lam_tx = math.radians(tx_lon)
    phi_rx = math.radians(rx_lat)
    lam_rx = math.radians(rx_lon)
    d_phi = phi_tx - phi_rx
    d_lam = lam_tx - lam_rx
    y = math.sin(d_lam) * math.cos(phi_tx)
    x = (math.cos(phi_rx) * math.sin(phi_tx)
         - math.sin(phi_rx) * math.cos(phi_tx) * math.cos(d_lam))
    rx_az = math.degrees(math.atan2(y, x)) % 360
    y2 = math.sin(-d_lam) * math.cos(phi_rx)
    x2 = (math.cos(phi_tx) * math.sin(phi_rx)
          - math.sin(phi_tx) * math.cos(phi_rx) * math.cos(-d_lam))
    tx_az = math.degrees(math.atan2(y2, x2)) % 360
    a = (math.sin(d_phi / 2) ** 2
         + math.cos(phi_rx) * math.cos(phi_tx) * math.sin(d_lam / 2) ** 2)
    c = 2 * math.atan2(math.sqrt(max(0.0, a)), math.sqrt(max(0.0, 1 - a)))
    km = 6371.0 * c
    try:
        if c > 1e-9:
            v_lat_rad = math.acos(
                math.cos(phi_rx) * math.cos(phi_tx)
                * abs(math.sin(d_lam / 2)) / math.sin(c / 2)
            )
        else:
            v_lat_rad = phi_rx
        v_lat = math.degrees(v_lat_rad) * (1 if tx_lat > rx_lat else -1)
        v_lon = (tx_lon + rx_lon) / 2.0
    except Exception:
        v_lat = _ABSENT
        v_lon = _ABSENT
    return band, km, rx_az, rx_lat, rx_lon, tx_az, tx_lat, tx_lon, v_lat, v_lon


def _ts_from_iso(iso: str) -> tuple[str, str, str]:
    """('2026-05-14T11:58:00Z' or '+00:00') → ('260514','1158','20260514_115800').

    Returns (date_yymmdd, time_hhmm, filename_ts).
    """
    s = iso.rstrip("Z").rstrip("+").rstrip("0").rstrip(":").rstrip("0")
    # robust: just parse via fromisoformat after stripping Z
    s = iso.replace("Z", "+00:00") if iso.endswith("Z") else iso
    from datetime import datetime
    dt = datetime.fromisoformat(s)
    return (
        dt.strftime("%y%m%d"),
        dt.strftime("%H%M"),
        dt.strftime("%Y%m%d_%H%M%S"),
    )


def _row_freq_mhz(cols: dict) -> float:
    """A wspr.spots row's frequency in MHz, at the best resolution it has.

    ``frequency_mhz_full`` is the decoder's frequency as it printed it
    (wspr-recorder, 2026-11-23 on); ``frequency_hz`` is the integer-Hz
    dedupe key every row has, and the only frequency of older rows.
    """
    full = cols.get("frequency_mhz_full")
    if full is not None:
        try:
            return float(full)
        except (TypeError, ValueError):
            pass
    return cols["frequency_hz"] / 1_000_000.0


def _format_extended_line(cols: dict, rx_call: str, rx_grid: str,
                           proxy_upload: bool = False) -> str:
    """Render one schema-v2 row dict as a 34-field wsprdaemon extended
    line (matches the file content wd-extend-spots wrote for v1).

    Geodesy is computed in-line; noise and overload fields are 0 until
    Phase 2 of the SQLite cutover lands.
    """
    date, hhmm, _ = _ts_from_iso(cols["time"])
    freq_mhz = _row_freq_mhz(cols)
    grid = cols.get("grid") or "none"
    # `drift_hz_per_s` was converted from wsprd's Hz/minute at producer
    # time; v1 extended format wants Hz/minute as int — convert back.
    drift_int = int(round((cols.get("drift_hz_per_s") or 0.0) * 60.0))
    metric_int = int(round((cols.get("metric") or 0.0) * 1000.0))
    band, km, rx_az, rx_lat, rx_lon, tx_az, tx_lat, tx_lon, v_lat, v_lon = (
        _derive_geo(grid, rx_grid, freq_mhz)
    )
    return _W_EXT_FMT % (
        date,
        hhmm,
        cols.get("sync_quality") or 0.0,
        float(cols["snr_db"]),
        cols.get("dt") or 0.0,
        freq_mhz,
        cols["callsign"],
        grid if grid != "none" else "none",
        int(cols["pwr_dbm"]),
        drift_int,
        int(cols.get("cycles") or 0),
        int(cols.get("jitter") or 0),
        int(cols.get("blocksize") or 0),
        metric_int,
        int(cols.get("decodetype") or 0),
        int(cols.get("ipass") or 0),
        int(cols.get("nhardmin") or 0),
        _wd_code(cols, 2),
        0.0,                                   # rms_noise (Phase 2)
        0.0,                                   # fft_noise (Phase 2)
        band,
        rx_grid,
        rx_call,
        int(round(km if km is not None else 0)),
        rx_az,
        rx_lat,
        rx_lon,
        tx_az,
        tx_lat,
        tx_lon,
        v_lat,
        v_lon,
        0,                                     # overloads_count (Phase 2)
        int(bool(proxy_upload)),               # proxy_upload_flag (field 33)
    )


def _wd_code(cols: dict, default: int) -> int:
    """wsprdaemon's pkt_mode for one spot row (tar field 17)."""
    mode = wspr_modes.resolve(cols)
    if mode is not None:
        return mode.wsprdaemon_code
    return int(cols.get("pkt_mode") or default)


def _format_noise_line(cols: dict) -> str:
    """Render a sink.db wspr.noise row → 15-field v1 noise.txt line.

    Sink.db only carries the calibrated values (rms_noise_dbm,
    fft_noise_dbm, overload_count); the 12 sox-derived stats are
    zeroed since they weren't captured at producer time.  Server-side
    parsers historically read fields 13-15 only.
    """
    return _NOISE_FMT % (
        0.0, 0.0, 0.0, 0.0,
        0.0, 0.0, 0.0, 0.0,
        0.0, 0.0, 0.0, 0.0,
        float(cols.get("rms_noise_dbm") or 0.0),
        float(cols.get("fft_noise_dbm") or 0.0),
        int(cols.get("overload_count") or 0),
    )


def _psk_cycle_key(time_iso: str) -> str:
    """Floor a psk row's ISO time to the 2-min wsprdaemon cycle boundary.

    Mirrors the wspr cycle alignment so a single tar can carry every
    mode's spots from the same upload window with consistent filenames.
    Falls back to the raw timestamp if parsing fails.
    """
    try:
        dt = _dt.datetime.fromisoformat(time_iso.replace("Z", "+00:00"))
    except (ValueError, AttributeError):
        return "000000_0000"
    cycle_minute = (dt.minute // 2) * 2
    return dt.strftime("%y%m%d_%H") + f"{cycle_minute:02d}"


def _render_routing_json(
    receivers_forward: dict,
    *,
    forward_to_wsprnet: Optional[bool] = None,
    wsprnet_reporter: Optional[tuple[str, str]] = None,
    psk_reporter: Optional[tuple[str, str]] = None,
    receivers: Optional[Sequence[str]] = None,
) -> bytes:
    """Emit routing.json from a {receiver_key: forward_bool} map.

    Receiver key: ``<RX_SITE>/<RECEIVER>``. When every receiver shares
    the same flag, collapse to a single ``default`` entry; otherwise
    emit ``default`` + per-receiver overrides. Producer always biases
    `default` toward True so an older server defaults to forwarding.

    ``psk_reporter`` is likewise station-level and optional: omitting it
    leaves every receiver reported under its own identity, which is the
    only safe default — see the server's `schema/psk_reporter.sql`.

    ``forward_to_wsprnet`` is a STATION-level setting and so is only ever
    written under ``default``: one switch for every spot this station
    ships, which is the contract the server reads.  ``None`` omits the
    key entirely rather than writing ``false`` — on the server, absent
    means "leave field 33 alone", and writing an explicit ``false`` from
    a station that simply has no opinion would switch off a legacy
    per-spot setting nobody asked us to touch.

    ``receivers`` names the receivers a transporter (B2, KFS-MAIN) carries
    rows for.  The server's sigmondb ingest accepts a chirp row's
    reporter_id only when it is the sender's own or appears here, under
    ``default.receivers``.  Written sorted and de-duplicated, so the bytes,
    and the content-hashed tar name, do not depend on the manifest's order.
    Empty or ``None`` writes nothing.
    """
    obj: dict = {}
    if not receivers_forward:
        obj = {"default": {"forward_to_pskreporter": True}}
    else:
        flags = set(receivers_forward.values())
        if len(flags) == 1:
            obj = {"default": {"forward_to_pskreporter": bool(flags.pop())}}
        else:
            # Mixed: pick the majority as default, override the minority.
            # Keeps routing.json compact even on a host with many receivers.
            n_true = sum(1 for v in receivers_forward.values() if v)
            default_flag = n_true >= (len(receivers_forward) / 2)
            obj = {"default": {"forward_to_pskreporter": bool(default_flag)}}
            for key, val in sorted(receivers_forward.items()):
                if bool(val) != default_flag:
                    obj[key] = {"forward_to_pskreporter": bool(val)}
    if forward_to_wsprnet is not None:
        obj["default"]["forward_to_wsprnet"] = bool(forward_to_wsprnet)
    if wsprnet_reporter is not None:
        call, grid = wsprnet_reporter
        if call:
            obj["default"]["wsprnet_reporter"] = {"call": call,
                                                  "grid": grid or ""}
    if psk_reporter is not None:
        call, grid = psk_reporter
        if call:
            # ⛔ Declared ONLY to merge.  The server's default is this
            # receiver's own rx_sign and grid — the identity it uses
            # posting to PSKReporter directly — so a station that says
            # nothing keeps exactly the credit and map pin it has.  Two
            # receivers become one reported station only by declaring the
            # SAME call and grid.  A declaration with no call is dropped
            # rather than half-applied: a grid alone cannot name a
            # reporter.
            obj["default"]["psk_reporter"] = {"call": call,
                                              "grid": grid or ""}
    if receivers:
        obj["default"]["receivers"] = sorted(set(receivers))
    return json.dumps(obj, sort_keys=True).encode() + b"\n"


def build_wsprdaemon_tar_from_records(
    records: Iterable,
    *,
    rx_call: str,
    rx_grid: str,
    receiver: str,
    rx_site: str,
    version: str = "4.0",
    client_info: Optional[tuple[str, str]] = None,
    compression: str = COMPRESSION_BZ2,
    compression_level: int = 9,
    tar_root: str = TAR_ROOT_NEW,
    forward_to_wsprnet: Optional[bool] = None,
    wsprnet_reporter: Optional[tuple[str, str]] = None,
    psk_reporter: Optional[tuple[str, str]] = None,
    receivers: Optional[Sequence[str]] = None,
) -> bytes:
    """Build a Phase 2 wsprdaemon tar from sink.db-style records.

    Records are split by `r.table`:

      wspr.spots → grouped by (band, mode, cycle) →
                   wspr/spots/<RX_SITE>/<RECEIVER>/<BAND>/<filename>
      wspr.noise → grouped by (band, cycle) →
                   wspr/noise/<RX_SITE>/<RECEIVER>/<BAND>/<filename>
      psk.spots  → grouped by (rx_site, receiver, mode, band, cycle) →
                   <mode>/<RX_SITE>/<RECEIVER>/<BAND>/<filename>.jsonl
                   (mode = `ft8`, `ft4`, future `msk144`, …; RX_SITE and
                   RECEIVER derived per-row so multi-receiver sinks stay
                   filed under each receiver's own identity)

    Spot records without a `table` attribute default to wspr.spots for
    back-compat with the file-source path that still emits naked
    spot records. Records carrying a `psk.spots` table also produce
    a ``routing.json`` at the tar root with the per-receiver forwarding
    flags collected from each row's ``forward_to_pskreporter`` field.

    ``forward_to_wsprnet`` asks the WD servers to post this station's WSPR
    spots to wsprnet.org on its behalf.  It is written BOTH ways on
    purpose — into ``routing.json`` AND into field 33 of every extended
    spot line — because the two are read by different server vintages: a
    server that predates the routing key reads field 33, and a tar whose
    routing.json were ever lost or rewritten still carries the station's
    intent in the spots themselves.  They cannot disagree, since both come
    from this one argument.

    ⚠ Turning it on does NOT stop this station posting to wsprnet
    directly; that is the WsprNet transport's own pipeline, and shipping
    both would double-post.  Switch them together.

    ``receivers`` declares the receivers this sender carries rows for (a
    transporter such as B2 or KFS-MAIN).  It rides in ``routing.json``
    ``default.receivers``, and triggers that file even on a chirp-only tar,
    because that is the tar the server checks it against.  chirp/<RX_SITE>
    stays the sender's site.
    """
    spot_groups: dict = {}
    noise_groups: dict = {}
    # psk records → grouped by (mode, band, cycle); each entry is a
    # list of dicts (one JSONL row each).
    psk_groups: dict = {}
    # Per-receiver forwarding intent collected from psk rows.
    receivers_forward: dict = {}
    # sigmondb rows → {(rx_site, receiver, table): [cols, ...]}
    chirp_groups: dict = {}
    chirp_skipped: set = set()
    chirp_newest = 0

    def _row_rx_identity(cols: dict) -> tuple:
        """Per-row receiver identity for diversity attribution.

        When several RX-888s feed one shared sink and a single
        merge-uploader ships the union, each spot/noise row must be
        filed under ITS OWN receiver's RX_SITE on wsprdaemon.org —
        NOT the uploader's identity — so per-receiver diversity stats
        stay correct.  The producer (wspr-recorder spot_sink) tags
        every row with `rx_call` / `rx_grid` / `radiod_id`; we derive
        the RX_SITE and RECEIVER arcname segments from those.

        Falls back to the uploader-level `rx_call` / `rx_grid` /
        `receiver` / `rx_site` args for rows that don't carry the
        per-row fields (the FileTreeSource path, and single-receiver
        deployments predating multi-RX tagging).  Returns
        (row_rx_call, row_rx_grid, row_receiver, row_rx_site).
        """
        row_call = (cols.get("rx_call") or rx_call or "").strip()
        row_grid = (cols.get("rx_grid") or rx_grid or "").strip()
        # RECEIVER path segment: the physical receiver, distinct from
        # the recorder host (all instances share one host).  radiod_id
        # is per-receiver (`bee1-status.local`); strip the mDNS suffix
        # and `radiod:` prefix for a clean path component.
        raw_recv = (
            cols.get("radiod_id") or cols.get("rx_source")
            or receiver or "rx"
        )
        row_recv = (
            raw_recv.replace("radiod:", "").replace("-status.local", "")
            or receiver or "rx"
        )
        row_site = _build_rx_site(row_call, row_grid) if row_call else rx_site
        return (row_call, row_grid, row_recv, row_site)

    for r in records:
        cols = getattr(r, "columns", None)
        if not cols:
            continue
        table = getattr(r, "table", "wspr.spots") or "wspr.spots"
        if table.startswith("sigmondb."):
            leaf = CHIRP_TABLES.get(table)
            if leaf is None:
                if table not in chirp_skipped:
                    chirp_skipped.add(table)
                    logger.warning(
                        "wsprdaemon-tar: no chirp/ mapping for %s; this "
                        "builder omits its rows (ship() holds such batches "
                        "before building)",
                        table)
                continue
            _, _, c_recv, c_site = _row_rx_identity(cols)
            chirp_groups.setdefault((c_site, c_recv, leaf), []).append(cols)
            try:
                chirp_newest = max(chirp_newest, int(r.time.timestamp()))
            except Exception:
                pass
            continue
        if table == "psk.spots":
            mode = (cols.get("mode") or "").lower()
            if mode not in ("ft8", "ft4", "msk144"):
                continue
            # psk-recorder's ChTailer doesn't set ``band`` on the row
            # (the schema field is server-side-only).  Derive it here
            # from frequency_hz so the tar arcname segment is the
            # canonical metre-band (20, 40, ...) — what
            # band_str_to_meters() on the wsprdaemon-server side
            # expects.  Falls back to 0 when frequency is missing or
            # outside the ham bands; server logs a warning + skips.
            band = cols.get("band")
            if not band:
                freq_hz = int(cols.get("frequency") or 0)
                band = _freq_to_band(freq_hz / 1_000_000.0) if freq_hz else 0
            cycle = _psk_cycle_key(cols.get("time", ""))
            # Per-row receiver identity — file each spot under ITS OWN
            # receiver's RX_SITE/RECEIVER, mirroring the WSPR path
            # (spot_groups keyed by rx_id).  Without the receiver in the
            # group key, every receiver sharing this merge-uploader's
            # sink collapses into one RX_SITE/RECEIVER subtree (the bare
            # base call), losing per-receiver identity at wsprdaemon-
            # server ingest.  reporter_id/host_call → callsign (may hold
            # a '/', which _build_rx_site encodes to '='); host_grid →
            # grid; radiod_id/rx_source → the physical receiver segment.
            psk_call = (
                cols.get("reporter_id") or cols.get("host_call")
                or rx_call or ""
            ).strip()
            psk_grid = (cols.get("host_grid") or rx_grid or "").strip()
            raw_recv = (
                cols.get("radiod_id") or cols.get("rx_source")
                or receiver or "rx"
            )
            psk_recv = (
                raw_recv.replace("radiod:", "").replace("-status.local", "")
                or receiver or "rx"
            )
            psk_site = (
                _build_rx_site(psk_call, psk_grid) if psk_call else rx_site
            )
            psk_groups.setdefault(
                (psk_site, psk_recv, mode, band, cycle), []
            ).append(cols)
            key = f"{psk_site}/{psk_recv}"
            # If any single row in this receiver's batch wants
            # forwarding=False, the receiver-level flag flips False.
            # Conservative: prefer NOT-forwarding when the producer
            # explicitly opted out for any row.
            existing = receivers_forward.get(key, True)
            receivers_forward[key] = existing and bool(
                cols.get("forward_to_pskreporter", True)
            )
            continue
        try:
            band = cols["band"]
            _, _, ts_filename = _ts_from_iso(cols["time"])
        except (KeyError, ValueError):
            logger.warning("wsprdaemon-tar: skipping malformed row: %r",
                           list(cols.keys()) if cols else cols)
            continue
        # Per-row receiver identity → keys the group so two receivers'
        # same-band-same-cycle rows land in distinct RX_SITE subtrees.
        rx_id = _row_rx_identity(cols)
        if table == "wspr.noise":
            # One noise row per (receiver, band, cycle); last write
            # wins inside a single batch (shouldn't happen but be
            # defensive).
            noise_groups[(rx_id, band, ts_filename)] = cols
        else:
            # The resolved name, so an older row named PKT16/PKT31 files
            # under F15/F30 like any other.
            known = wspr_modes.resolve(cols)
            try:
                mode = known.name if known is not None else cols["mode"]
            except KeyError:
                logger.warning("wsprdaemon-tar: spot row missing `mode`: %r",
                               list(cols.keys()))
                continue
            spot_groups.setdefault(
                (rx_id, band, mode, ts_filename), []
            ).append(cols)

    # A tar of chirp rows alone takes its member mtime from the rows, not
    # the clock, so the same rows always make the same bytes — and so the
    # same content-hashed name, which the server skips as already done.
    fixed_mtime = (
        chirp_newest
        if chirp_groups and not (spot_groups or noise_groups or psk_groups)
        else None
    )
    raw_buf = io.BytesIO()
    with tarfile.open(fileobj=raw_buf, mode="w:") as tf:
        _tar_add_bytes(tf, "uploads_config.txt", _config_bytes(version, station_software()),
                       mtime=fixed_mtime)
        if client_info is not None:
            reporter_id, pubkey = client_info
            _tar_add_bytes(
                tf, "client_upload_info.txt",
                _client_info_bytes(reporter_id, pubkey),
                mtime=fixed_mtime,
            )
        # ⚠ Also emitted for a WSPR-ONLY tar when the station declared a
        # wsprnet setting.  Gating routing.json on psk rows alone would mean
        # a station with no ft8/ft4 at all — exactly the kind that proxies
        # its wsprnet uploads — could never send the switch.
        # Likewise for a CHIRP-ONLY tar from a transporter that declares
        # the receivers it carries: the server checks each chirp row's
        # reporter against that list, in this tar.
        if (psk_groups or forward_to_wsprnet is not None
                or wsprnet_reporter or psk_reporter or receivers):
            _tar_add_bytes(
                tf, "routing.json",
                _render_routing_json(
                    receivers_forward,
                    forward_to_wsprnet=forward_to_wsprnet,
                    wsprnet_reporter=wsprnet_reporter,
                    psk_reporter=psk_reporter,
                    receivers=receivers),
                mtime=fixed_mtime,
            )
        for (rx_id, band, mode, ts_filename), rows in spot_groups.items():
            row_call, row_grid, row_recv, row_site = rx_id
            # Every mode gets the 34-field extended line; field 17 carries
            # the mode's wsprdaemon code.  The WD servers skip any spot line
            # under 34 fields, so the 11-field short line FST4W once got
            # here never landed (found 2026-11-11).  Per-row identity: the
            # line carries this receiver's call+grid, not the uploader's.
            lines = [_format_extended_line(
                         r, row_call, row_grid,
                         proxy_upload=bool(forward_to_wsprnet))
                     for r in rows]
            content = ("\n".join(lines) + "\n").encode()
            filename = f"{row_recv}_{band}_{mode}_{ts_filename}_wd_spots.txt"
            arcname = f"{tar_root}/spots/{row_site}/{row_recv}/{band}/{filename}"
            _tar_add_bytes(tf, arcname, content)
        for (rx_id, band, ts_filename), row in noise_groups.items():
            row_call, row_grid, row_recv, row_site = rx_id
            content = (_format_noise_line(row) + "\n").encode()
            # Filename: <RECEIVER>_<BAND>_<YYYYMMDD>_<HHMMSS>_noise.txt
            filename = f"{row_recv}_{band}_{ts_filename}_noise.txt"
            arcname = f"{tar_root}/noise/{row_site}/{row_recv}/{band}/{filename}"
            _tar_add_bytes(tf, arcname, content)
        for (psk_site, psk_recv, mode, band, cycle), rows in psk_groups.items():
            # One JSONL row per spot, ordered by time then frequency
            # for byte-stable retries.
            rows_sorted = sorted(
                rows,
                key=lambda c: (c.get("time", ""), c.get("frequency", 0)),
            )
            lines = [json.dumps(c, default=str, sort_keys=True) for c in rows_sorted]
            content = ("\n".join(lines) + "\n").encode()
            filename = f"{cycle}_{mode}.jsonl"
            arcname = f"{mode}/{psk_site}/{psk_recv}/{band}/{filename}"
            _tar_add_bytes(tf, arcname, content)
        for (c_site, c_recv, leaf), rows in sorted(chirp_groups.items()):
            # Lines sort by their own text, so the bytes do not depend on
            # the order the source handed the rows over.
            lines = sorted(json.dumps(c, sort_keys=True, default=str)
                           for c in rows)
            content = ("\n".join(lines) + "\n").encode()
            arcname = f"{CHIRP_SUBDIR}/{c_site}/{c_recv}/{leaf}.jsonl"
            _tar_add_bytes(tf, arcname, content, mtime=fixed_mtime)
    return _compress_tar_bytes(
        raw_buf.getvalue(),
        compression=compression, level=compression_level,
    )


# ---------- SFTP transport ----------


class WsprdaemonTarSftp(_ReceiptsMixin):
    """Ships a bzip2 tar of WSPR spot/noise files to wsprdaemon.org via
    SFTP using ``.part``-then-rename.

    ``servers`` is a list of host-only strings (``["gw1.wsprdaemon.org",
    "gw2.wsprdaemon.org"]``); the SFTP login user is derived from
    ``StationIdentity.call`` (``AC0G/B1`` → ``AC0G_B1``) unless overridden.
    """

    # Schema versions actually written by producers (as of 2026-05-23):
    #   wspr.spots: SCHEMA_VERSION=2 (wspr-recorder spot_sink)
    #   wspr.noise: NOISE_SCHEMA_VERSION=1 (wspr-recorder spot_sink)
    #   psk.spots:  schema_version=2 (psk-recorder ch_tailer)
    # Pre-2026-05-23 this declared [3] for wspr.spots/noise, which
    # was aspirational — no producer ever wrote v3.  ACCEPTS is
    # currently advisory (no orchestrator gate enforces it), so the
    # mismatch wasn't causing the upload failure on its own — but the
    # inconsistency made future strict-mode enforcement a footgun.
    # Listing the actually-written versions plus [3] keeps room for
    # producers to bump without breaking deliveries.
    ACCEPTS = {
        "wspr.spots": [1, 2, 3],
        "wspr.noise": [1, 2, 3],
        "psk.spots": [2],
        "sigmondb.arrival": [1],
        "sigmondb.capture": [1],
    }

    def __init__(
        self,
        *,
        servers: Sequence[str],
        spool_root: Path | str = "",
        sftp_user: Optional[str] = None,
        remote_path: str = "uploads",
        connect_timeout_sec: int = 10,
        xfer_timeout_sec: int = 90,
        version: str = "4.0",
        upload_id: Optional[str] = None,
        name: Optional[str] = None,
        receiver: Optional[str] = None,
        fallback_ftp: Optional["WsprdaemonTarFtp"] = None,
        primary_table_name: str = "wspr.spots",
        compression: str = COMPRESSION_BZ2,
        compression_level: int = 9,
        tar_root: str = TAR_ROOT_NEW,
        known_hosts_file: Optional[str] = None,
        ssh_control_dir: Optional[Path | str] = None,
        forward_to_wsprnet: Optional[bool] = None,
        wsprnet_reporter: Optional[tuple[str, str]] = None,
        psk_reporter: Optional[tuple[str, str]] = None,
        tar_tag: Optional[str] = None,
        receivers: Optional[Sequence[str]] = None,
        reconcile_timeout_sec: int = 300,
    ):
        self.tar_tag = check_tar_tag(tar_tag)
        self.servers = list(servers)
        # The receipt fetch runs on the daemon's main loop; bound it.
        self.reconcile_timeout_sec = reconcile_timeout_sec
        # Set by ``build_entry``: the watermark store and pipeline name.
        self.delivery_log = None
        self.delivery_pipeline: Optional[str] = None
        self.last_reconcile_error = ""
        # Station-level: ask the WD servers to post our WSPR spots to
        # wsprnet.org.  None = say nothing, which leaves whatever the
        # server already believes untouched.
        self.forward_to_wsprnet = forward_to_wsprnet
        self.wsprnet_reporter = wsprnet_reporter
        self.psk_reporter = psk_reporter
        # Receivers this sender carries rows for (transporters only);
        # routing.json default.receivers.  Empty = say nothing.
        self.receivers = list(receivers or [])
        self.spool_root = Path(spool_root) if spool_root else None
        self.sftp_user_override = sftp_user
        # Writable known_hosts (see _default_known_hosts) — avoids the
        # ProtectHome=read-only "can't write ~/.ssh/known_hosts" warning.
        self.known_hosts_file = known_hosts_file or _default_known_hosts()
        # Resolved ONCE, at construction: the daemon rebuilds transports
        # between pumps, so a per-call probe would stat /run on every tar for
        # an answer that does not change.  None means "do not multiplex",
        # which is always a correct answer (see _ssh_control_dir).
        self._ssh_control_path = _ssh_control_path(
            Path(ssh_control_dir) if ssh_control_dir is not None
            else _ssh_control_dir(),
            servers=self.servers, user=sftp_user or "")
        self.remote_path = remote_path
        self.connect_timeout_sec = connect_timeout_sec
        self.xfer_timeout_sec = xfer_timeout_sec
        self.version = version
        self.upload_id = upload_id
        self.name = name or f"wsprdaemon-tar-sftp:{','.join(servers)}"
        self.tar_root = tar_root
        # Compression knobs. zstd-9 is the post-PR-5 default after the
        # B4-100 benchmark; bz2 stays selectable for hosts shipping to
        # an older wsprdaemon-server build.
        self.compression = compression
        self.compression_level = int(compression_level)
        # `receiver` is only needed for the SqliteSource path, where it
        # forms the per-band tar-arcname segment.  The legacy file path
        # derives it from the spool_root directory layout instead.
        self.receiver = receiver
        # The "primary" logical table this transport's watermark is keyed
        # on.  Defaults to "wspr.spots" for backward compat with the old
        # single-table SqliteSource pipeline; pass "wspr.cycle" when wired
        # behind a WsprCycleSource so the cycle-aligned watermark gets a
        # distinct key.  See sources/wspr_cycle.py for the rationale.
        self._primary_table = primary_table_name
        # Optional FTP fallback used only when every SFTP server fails
        # (typically first-time bootstrap before the gateway has the
        # reporter's pubkey).  When wired, the FTP path includes
        # ``client_upload_info.txt`` so the gateway can auto-provision
        # SFTP access for the next cycle.
        self.fallback_ftp = fallback_ftp

    # -- Transport protocol --

    def primary_table(self) -> str:
        # Caller-configurable so a cycle-aligned source (WsprCycleSource)
        # can park its watermark on "wspr.cycle" rather than colliding
        # with the table-keyed pipelines that read raw rows.
        return self._primary_table

    def batch_policy(self) -> BatchPolicy:
        return BatchPolicy(max_records=10_000)

    def ship(self, batch: RecordBatch, identity) -> Outcome:
        if self.tar_tag is None and _has_sigmondb(batch):
            return Outcome.permanent_failure(_UNTAGGED_MSG)
        unmapped = _unmapped_tables(batch)
        if unmapped:
            # Never ack these rows: an ack advances the cursor past them.
            # Hold the whole batch.  A mixed batch's mapped rows wait with
            # it to keep order; only a multi-table source can produce one.
            reason = ("no chirp/ mapping for " + ", ".join(unmapped)
                      + " in this hs-uploader build; rows kept, restart the "
                        "daemon onto a release that carries it")
            logger.warning("wsprdaemon-tar: %s", reason)
            return Outcome.retry_later(reason)
        try:
            tar_bytes = self._build_tar(batch, identity)
        except Exception as exc:
            return Outcome.permanent_failure(f"tar build failed: {exc}")
        if tar_bytes is None:
            return Outcome.acked()       # nothing to ship in this batch
        tar_name = self._tar_name(identity, batch=batch, tar_bytes=tar_bytes)
        outcome, server = self._upload_tar(tar_bytes, tar_name, identity)
        if outcome.kind == "retry_later" and self.fallback_ftp is not None:
            logger.warning(
                "WsprdaemonTarSftp: all SFTP servers failed — "
                "attempting FTP fallback (will include client_upload_info.txt "
                "so the gateway can auto-provision SFTP for the next cycle)"
            )
            # Recorded here, once, under this pipeline; the fallback's
            # own ship would record it again if it had a log.
            outcome = self.fallback_ftp._ship(batch, identity)
            self._record_send(outcome,
                              remote_path=self.fallback_ftp.remote_path)
            return outcome
        # On a successful ship, carry the wire size so the shim can
        # report the per-cycle tar byte count in its journal line.
        if outcome.succeeded and tar_bytes is not None:
            outcome = _sent(outcome, tar_bytes, tar_name, server)
            self._record_send(outcome)
        return outcome

    def serialize_for_retry(self, batch: RecordBatch, identity) -> bytes:
        # Rebuild deterministically so a replay re-sends bit-identical bytes.
        unmapped = _unmapped_tables(batch)
        if unmapped:
            return _HOLD_MAGIC + ",".join(unmapped).encode()
        tar_bytes = self._build_tar(batch, identity)
        return tar_bytes if tar_bytes is not None else b""

    # -- tar-build dispatch (file path vs sqlite path) --

    def _build_tar(self, batch: RecordBatch, identity) -> Optional[bytes]:
        """Branch between FileTreeSource records (payload_path) and
        SqliteSource records (columns).  Returns None if there's
        nothing to ship (empty batch, or all rows malformed)."""
        rx_site = _build_rx_site(identity.call, identity.grid)
        paths = [r.payload_path for r in batch.records if getattr(r, "payload_path", None)]
        col_records = [r for r in batch.records
                       if getattr(r, "columns", None)
                       and not getattr(r, "payload_path", None)]
        if paths and self.spool_root is not None:
            return build_wsprdaemon_tar(
                paths,
                root=self.spool_root,
                rx_site=rx_site,
                version=self.version,
                compression=self.compression,
                compression_level=self.compression_level,
                tar_root=self.tar_root,
            )
        if col_records:
            if not self.receiver:
                raise ValueError(
                    "WsprdaemonTarSftp: SqliteSource records require "
                    "`receiver=` to be set at construction time "
                    "(it forms the tar arcname segment).  "
                    "Pass receiver from WD_RECEIVER_NAME in the shim."
                )
            return build_wsprdaemon_tar_from_records(
                col_records,
                rx_call=identity.call,
                rx_grid=identity.grid,
                receiver=self.receiver,
                rx_site=rx_site,
                version=self.version,
                compression=self.compression,
                compression_level=self.compression_level,
                tar_root=self.tar_root,
                forward_to_wsprnet=self.forward_to_wsprnet,
                wsprnet_reporter=self.wsprnet_reporter,
                psk_reporter=self.psk_reporter,
                receivers=self.receivers,
            )
        return None

    def replay(self, payload_blob: bytes, identity) -> Outcome:
        if payload_blob.startswith(_HOLD_MAGIC):
            tables = payload_blob[len(_HOLD_MAGIC):].decode(errors="replace")
            if all(t in CHIRP_TABLES for t in tables.split(",")):
                # This build maps them now: dead-letter the marker at once;
                # the cursor never moved, so the next pump re-reads the rows.
                return Outcome.permanent_failure(
                    f"hold released: {tables} now mapped")
            logger.warning("wsprdaemon-tar: still no chirp/ mapping for %s; "
                           "rows kept", tables)
            return Outcome.retry_later(f"no chirp/ mapping for {tables}")
        # NB: replay's payload_blob is whatever ``serialize_for_retry``
        # produced when the deliverable was first queued — an SFTP-flavor
        # tar without ``client_upload_info.txt``.  We deliberately do NOT
        # chain to ``fallback_ftp.replay`` here: handing an SFTP-flavor
        # blob to FTP would bypass the gateway's auto-provisioning hook
        # (the whole point of the FTP fallback is to deliver
        # ``client_upload_info.txt``).  The FTP fallback only fires from
        # ``ship()``, where the batch is still available to rebuild a
        # proper FTP-shaped tar.
        tar_name = self._tar_name(identity, tar_bytes=payload_blob)
        outcome, server = self._upload_tar(payload_blob, tar_name, identity)
        if outcome.succeeded:
            outcome = _sent(outcome, payload_blob, tar_name, server)
            self._record_send(outcome)
        return outcome

    # -- gateway receipts --

    def _fetch_for(self, dest_id: str, days: list[str], identity):
        if dest_id.startswith("ftp:"):
            if self.fallback_ftp is None:
                self._fetch_failed(f"{dest_id}: no FTP fallback configured")
                return None
            got = self.fallback_ftp.fetch_receipts(dest_id, days, identity)
            if got is None:
                self._fetch_failed(
                    self.fallback_ftp.last_reconcile_error
                    or f"{dest_id}: receipt fetch failed")
            return got
        return self.fetch_receipts(dest_id, days, identity)

    def fetch_receipts(self, server: str, days: list[str],
                       identity) -> Optional[dict[str, str]]:
        """Read ``<receipts>/<day>.tsv`` for each day in one sftp session.

        Same login, key and ssh options as the put.  A day the gateway
        has no file for is absent from the result; None when the session
        failed (rc != 0).
        """
        rdir = receipts_dir(self.remote_path)
        with tempfile.TemporaryDirectory(prefix="wd-receipts-") as tmp:
            lines = [f"-get {rdir}/{d}.tsv {tmp}/{d}.tsv" for d in days]
            batch = ("\n".join(lines + ["quit"]) + "\n").encode()
            rc, out = self._run_sftp(server, batch, identity,
                                     timeout=self.reconcile_timeout_sec,
                                     server_alive=RECEIPT_SERVER_ALIVE)
            if rc != 0:
                why = f"{server}: sftp rc={rc}: {out.strip()[-200:]}"
                self._fetch_failed(why)
                logger.warning("WsprdaemonTarSftp: receipt fetch %s", why)
                return None
            got: dict[str, str] = {}
            for d in days:
                f = Path(tmp) / f"{d}.tsv"
                if f.is_file():
                    got[d] = f.read_bytes().decode("utf-8", errors="replace")
            return got

    # -- internals --

    def _sftp_user(self, identity) -> str:
        if self.sftp_user_override:
            return self.sftp_user_override
        return identity.call.replace("/", "_") if identity.call else "wsprdaemon"

    def _tar_name(self, identity, batch: Optional[RecordBatch] = None,
                  tar_bytes: Optional[bytes] = None) -> str:
        # Cycle-aligned tar name when batch.records are available:
        # ``<upload_id>_YYMMDD_HHMM.tbz`` derived from the records'
        # WSPR cycle time.  This gives one stable name per cycle so
        # concurrent pipeline pumps can't collide on the SFTP side.
        # Falls back to upload-time only when no records are available
        # (replay path, or empty batch).
        upload_id = (
            self.upload_id
            or (identity.call.replace("/", "_") if identity.call else "wsprdaemon")
        )
        if batch is not None and batch.records:
            ts = batch.records[0].time.strftime("%y%m%d_%H%M")
        else:
            ts = time.strftime("%y%m%d_%H%M_%S", time.gmtime())
        if self.tar_tag:
            if tar_bytes is None:
                raise ValueError("a tar_tag name needs tar_bytes to hash")
            # ⚠ The gateway skips any path it has already processed, and a
            # same-named tar overwrites.  A chirp tar named like a spot tar
            # (same upload_id, same minute) would erase that minute's spots
            # or be dropped as done.  The tag plus a hash of the bytes keep
            # the namespaces apart and make each distinct content distinct.
            digest = hashlib.sha256(tar_bytes).hexdigest()[:8]
            return f"{upload_id}_{self.tar_tag}_{ts}_{digest}.tbz"
        return f"{upload_id}_{ts}.tbz"

    def _upload_tar(
        self, tar_bytes: bytes, tar_name: str, identity
    ) -> tuple[Outcome, str]:
        """Upload to the first server that accepts.

        Returns ``(outcome, server)``; ``server`` names the accepting
        gateway, or "" when none accepted.
        """
        _ensure_identity_key(identity)
        with tempfile.NamedTemporaryFile(
            "wb", suffix=".tbz", delete=False,
        ) as fh:
            tar_path = Path(fh.name)
            fh.write(tar_bytes)
        try:
            for server in self.servers:
                ok, output = self._sftp_put(server, tar_path, tar_name, identity)
                if ok:
                    return Outcome.acked(), server
                logger.warning(
                    "WsprdaemonTarSftp: %s failed: %s",
                    server, output[-200:].strip(),
                )
            return Outcome.retry_later(
                f"all sftp servers failed: {self.servers}"
            ), ""
        finally:
            try:
                tar_path.unlink()
            except OSError:
                pass

    def _sftp_put(
        self, server: str, tar_path: Path, tar_name: str, identity
    ) -> tuple[bool, str]:
        batch = self._sftp_batch_cmd(tar_path, tar_name)
        rc, out = self._run_sftp(server, batch, identity)
        if rc == 0:
            return True, out
        if _HOST_KEY_ERR.search(out):
            logger.warning(
                "host key change for %s — clearing known_hosts entry",
                server,
            )
            self._remove_host_key(server)
            # ⛔ NO MULTIPLEXING ON THE HOST-KEY RETRY.  A live master was
            # authenticated against the key we have just decided is stale;
            # reusing it would carry the tar over the very connection whose
            # identity is in question, and would report success.  Forcing a
            # fresh connection is what makes clearing known_hosts mean
            # anything.
            self._close_control_master(server, identity)
            rc, out = self._run_sftp(
                server, batch, identity,
                extra_opts=["StrictHostKeyChecking=accept-new"],
                multiplex=False,
            )
            if rc == 0:
                return True, out
        return False, out

    def _sftp_batch_cmd(self, tar_path: Path, tar_name: str) -> bytes:
        part = f"{self.remote_path}/{tar_name}.part"
        dest = f"{self.remote_path}/{tar_name}"
        return f"put {tar_path} {part}\nrename {part} {dest}\n".encode()

    def _run_sftp(
        self,
        server: str,
        batch_cmd: bytes,
        identity,
        extra_opts: Optional[list[str]] = None,
        multiplex: bool = True,
        timeout: Optional[float] = None,
        server_alive: Optional[tuple[str, str]] = None,
    ) -> tuple[int, str]:
        """``server_alive`` = (interval, count) puts those keepalives on the
        session, once.  None keeps the put's behaviour: the defaults, and
        only on a multiplexed session."""
        if timeout is None:
            timeout = self.xfer_timeout_sec
        cmd = [
            "sftp", "-b", "-",
            "-o", "BatchMode=yes",
            "-o", f"ConnectTimeout={self.connect_timeout_sec}",
            # Use a writable known_hosts so sftp can persist gateway host
            # keys under ProtectHome=read-only (and ignore the immutable
            # system file).  StrictHostKeyChecking=accept-new records a
            # new gateway's key on first contact but still rejects a
            # CHANGED key (the _remove_host_key retry path handles a
            # legitimate gateway rekey).
            "-o", f"UserKnownHostsFile={self.known_hosts_file}",
            "-o", "GlobalKnownHostsFile=/dev/null",
            "-o", "StrictHostKeyChecking=accept-new",
        ]
        muxed = bool(multiplex and self._ssh_control_path)
        if muxed:
            cmd += [
                "-o", "ControlMaster=auto",
                "-o", f"ControlPath={self._ssh_control_path}",
                "-o", f"ControlPersist={SSH_CONTROL_PERSIST}",
            ]
        # ⚠ ssh takes the FIRST value of an option, so each keepalive
        # appears exactly once; never append another through extra_opts.
        if server_alive is not None or muxed:
            interval, count = server_alive or (
                SSH_SERVER_ALIVE_INTERVAL, SSH_SERVER_ALIVE_COUNT_MAX)
            cmd += [
                "-o", f"ServerAliveInterval={interval}",
                "-o", f"ServerAliveCountMax={count}",
            ]
        if identity.ssh_key_file:
            cmd += ["-i", identity.ssh_key_file]
        for opt in extra_opts or []:
            cmd += ["-o", opt]
        cmd.append(f"{self._sftp_user(identity)}@{server}")
        try:
            result = subprocess.run(
                cmd,
                input=batch_cmd,
                capture_output=True,
                timeout=timeout,
            )
            return result.returncode, (
                result.stdout + result.stderr
            ).decode(errors="replace")
        except subprocess.TimeoutExpired:
            return 1, "sftp timed out"

    def _close_control_master(self, server: str, identity) -> None:
        """Tear down any live master to ``server`` (``ssh -O exit``).

        Best effort: no master is the normal case and `ssh -O exit` then exits
        non-zero, which is not a failure of anything.
        """
        if not self._ssh_control_path:
            return
        subprocess.run(
            ["ssh", "-O", "exit",
             "-o", f"ControlPath={self._ssh_control_path}",
             f"{self._sftp_user(identity)}@{server}"],
            capture_output=True,
        )

    def _remove_host_key(self, server: str) -> None:
        # Operate on the same writable known_hosts the sftp commands use
        # (NOT ~/.ssh, which is read-only under ProtectHome).  ssh-keygen
        # -R is a no-op if the file or entry is absent.
        subprocess.run(
            ["ssh-keygen", "-f", self.known_hosts_file, "-R", server],
            capture_output=True,
        )


# ---------- FTP fallback transport ----------


class WsprdaemonTarFtp(_ReceiptsMixin):
    """FTP fallback to wsprdaemon.org gateways.

    Identical tar layout to ``WsprdaemonTarSftp`` but with
    ``client_upload_info.txt`` included (the gateway uses it to
    auto-provision SFTP access for the reporter on the next cycle).
    Auth is anonymous-style user/password from a file.
    """

    # Mirrors WsprdaemonTarSftp.ACCEPTS — same producer / same payload.
    ACCEPTS = {
        "wspr.spots": [1, 2, 3],
        "wspr.noise": [1, 2, 3],
        "psk.spots": [2],
        "sigmondb.arrival": [1],
        "sigmondb.capture": [1],
    }

    def __init__(
        self,
        *,
        servers: Sequence[str],
        spool_root: Path | str = "",
        ftp_user: str = FTP_BOOTSTRAP_USER,
        ftp_password_file: Optional[Path | str] = None,
        ftp_password: Optional[str] = None,
        remote_path: str = "upload",
        timeout_sec: int = 90,
        version: str = "4.0",
        upload_id: Optional[str] = None,
        name: Optional[str] = None,
        receiver: Optional[str] = None,
        compression: str = COMPRESSION_BZ2,
        compression_level: int = 9,
        tar_root: str = TAR_ROOT_NEW,
        forward_to_wsprnet: Optional[bool] = None,
        wsprnet_reporter: Optional[tuple[str, str]] = None,
        psk_reporter: Optional[tuple[str, str]] = None,
        tar_tag: Optional[str] = None,
        receivers: Optional[Sequence[str]] = None,
        reconcile_timeout_sec: int = 300,
    ):
        self.tar_tag = check_tar_tag(tar_tag)
        self.servers = list(servers)
        # The receipt fetch runs on the daemon's main loop; bound it.
        self.reconcile_timeout_sec = reconcile_timeout_sec
        # Set by ``build_entry``: the watermark store and pipeline name.
        self.delivery_log = None
        self.delivery_pipeline: Optional[str] = None
        self.last_reconcile_error = ""
        self.forward_to_wsprnet = forward_to_wsprnet
        self.wsprnet_reporter = wsprnet_reporter
        self.psk_reporter = psk_reporter
        # Receivers this sender carries rows for (transporters only);
        # routing.json default.receivers.  Empty = say nothing.
        self.receivers = list(receivers or [])
        self.spool_root = Path(spool_root) if spool_root else None
        self.ftp_user = ftp_user
        self.ftp_password_file = (
            Path(ftp_password_file) if ftp_password_file else None
        )
        self.ftp_password = ftp_password  # used when no file provided
        self.remote_path = remote_path
        self.timeout_sec = timeout_sec
        self.version = version
        self.upload_id = upload_id
        self.name = name or f"wsprdaemon-tar-ftp:{','.join(servers)}"
        # SqliteSource path needs the receiver name for the tar arcname.
        # Optional; only required when records carry `columns` rather
        # than `payload_path`.
        self.receiver = receiver
        # Compression carried through to build_wsprdaemon_tar*; the FTP
        # path stays in sync with SFTP so a fallback shipment is the
        # same wire format the server would have received via SFTP.
        self.compression = compression
        self.compression_level = int(compression_level)
        self.tar_root = tar_root

    def primary_table(self) -> str:
        return "wspr.spots"

    def batch_policy(self) -> BatchPolicy:
        return BatchPolicy(max_records=10_000)

    def ship(self, batch: RecordBatch, identity) -> Outcome:
        outcome = self._ship(batch, identity)
        self._record_send(outcome)
        return outcome

    def _ship(self, batch: RecordBatch, identity) -> Outcome:
        """Ship without recording (the SFTP leg records its fallback)."""
        if self.tar_tag is None and _has_sigmondb(batch):
            return Outcome.permanent_failure(_UNTAGGED_MSG)
        try:
            tar_bytes = self._build_tar(batch, identity)
        except Exception as exc:
            return Outcome.permanent_failure(f"tar build failed: {exc}")
        if tar_bytes is None:
            return Outcome.acked()
        return self._upload(
            tar_bytes,
            self._tar_name(identity, batch=batch, tar_bytes=tar_bytes))

    def serialize_for_retry(self, batch: RecordBatch, identity) -> bytes:
        tar_bytes = self._build_tar(batch, identity)
        return tar_bytes if tar_bytes is not None else b""

    def _build_tar(self, batch: RecordBatch, identity) -> Optional[bytes]:
        """Same dispatch shape as WsprdaemonTarSftp._build_tar — choose
        between FileTreeSource records (payload_path) and SqliteSource
        records (columns).  FTP path always includes client_info."""
        rx_site = _build_rx_site(identity.call, identity.grid)
        # reporter_id must be a valid Linux username (the gateway runs
        # ``useradd $reporter_id`` to provision SFTP).  Apply the same
        # ``/`` → ``_`` transform that WsprdaemonTarSftp._sftp_user uses
        # so the linux user the gateway creates exactly matches the
        # SFTP login user the client will later try to authenticate as.
        reporter_id = (
            identity.call.replace("/", "_") if identity.call else "wsprdaemon"
        )
        _ensure_identity_key(identity)
        client_info = (reporter_id, identity.public_key())
        paths = [r.payload_path for r in batch.records if getattr(r, "payload_path", None)]
        col_records = [r for r in batch.records
                       if getattr(r, "columns", None)
                       and not getattr(r, "payload_path", None)]
        if paths and self.spool_root is not None:
            return build_wsprdaemon_tar(
                paths,
                root=self.spool_root,
                rx_site=rx_site,
                version=self.version,
                client_info=client_info,
                compression=self.compression,
                compression_level=self.compression_level,
                tar_root=self.tar_root,
            )
        if col_records:
            if not self.receiver:
                raise ValueError(
                    "WsprdaemonTarFtp: SqliteSource records require "
                    "`receiver=` to be set at construction time."
                )
            return build_wsprdaemon_tar_from_records(
                col_records,
                rx_call=identity.call,
                rx_grid=identity.grid,
                receiver=self.receiver,
                rx_site=rx_site,
                version=self.version,
                client_info=client_info,
                compression=self.compression,
                compression_level=self.compression_level,
                tar_root=self.tar_root,
                forward_to_wsprnet=self.forward_to_wsprnet,
                wsprnet_reporter=self.wsprnet_reporter,
                psk_reporter=self.psk_reporter,
                receivers=self.receivers,
            )
        return None

    def replay(self, payload_blob: bytes, identity) -> Outcome:
        outcome = self._upload(
            payload_blob, self._tar_name(identity, tar_bytes=payload_blob))
        self._record_send(outcome)
        return outcome

    def fetch_receipts(self, server: str, days: list[str],
                       identity=None) -> Optional[dict[str, str]]:
        """RETR ``<receipts>/<day>.tsv`` for each day from ``ftp:<host>``.

        Logs in with this transport's own FTP credentials; ``identity`` is
        accepted only so both legs share one call shape, and is ignored.

        A 550 (no such file) leaves the day out; a connection or login
        error returns None.
        """
        import ftplib
        host = server[4:] if server.startswith("ftp:") else server
        rdir = receipts_dir(self.remote_path)
        got: dict[str, str] = {}
        try:
            with ftplib.FTP(timeout=self.reconcile_timeout_sec) as ftp:
                ftp.connect(host)
                ftp.login(user=self.ftp_user, passwd=self._password())
                ftp.set_pasv(True)
                for d in days:
                    buf = io.BytesIO()
                    try:
                        ftp.retrbinary(f"RETR {rdir}/{d}.tsv", buf.write)
                    except ftplib.error_perm as exc:
                        if str(exc).startswith("550"):
                            continue
                        raise
                    got[d] = buf.getvalue().decode("utf-8", errors="replace")
        except (ftplib.Error, OSError) as exc:
            why = f"{server}: {exc}"
            self.last_reconcile_error = why
            self._fetch_failed(why)
            logger.warning("WsprdaemonTarFtp: receipt fetch %s", why)
            return None
        return got

    # -- internals --

    def _password(self) -> str:
        if self.ftp_password_file and self.ftp_password_file.exists():
            return self.ftp_password_file.read_text().strip()
        # Fall back to the shared wsprdaemon bootstrap credential so a manifest
        # that omits ftp_password still authenticates (see FTP_BOOTSTRAP_*).
        return self.ftp_password or FTP_BOOTSTRAP_PASSWORD

    def _tar_name(self, identity, batch: Optional[RecordBatch] = None,
                  tar_bytes: Optional[bytes] = None) -> str:
        # Same cycle-aligned tar name policy as WsprdaemonTarSftp.
        upload_id = (
            self.upload_id
            or (identity.call.replace("/", "_") if identity.call else "wsprdaemon")
        )
        if batch is not None and batch.records:
            ts = batch.records[0].time.strftime("%y%m%d_%H%M")
        else:
            ts = time.strftime("%y%m%d_%H%M_%S", time.gmtime())
        if self.tar_tag:
            if tar_bytes is None:
                raise ValueError("a tar_tag name needs tar_bytes to hash")
            # ⚠ The gateway skips any path it has already processed, and a
            # same-named tar overwrites.  A chirp tar named like a spot tar
            # (same upload_id, same minute) would erase that minute's spots
            # or be dropped as done.  The tag plus a hash of the bytes keep
            # the namespaces apart and make each distinct content distinct.
            digest = hashlib.sha256(tar_bytes).hexdigest()[:8]
            return f"{upload_id}_{self.tar_tag}_{ts}_{digest}.tbz"
        return f"{upload_id}_{ts}.tbz"

    def _upload(self, tar_bytes: bytes, tar_name: str) -> Outcome:
        import ftplib
        last_err = "no servers configured"
        for server in self.servers:
            try:
                with ftplib.FTP(timeout=self.timeout_sec) as ftp:
                    ftp.connect(server)
                    ftp.login(user=self.ftp_user, passwd=self._password())
                    ftp.set_pasv(True)
                    bio = io.BytesIO(tar_bytes)
                    ftp.storbinary(
                        f"STOR {self.remote_path}/{tar_name}", bio,
                    )
                return _sent(Outcome.acked(), tar_bytes, tar_name,
                             f"ftp:{server}")
            except (ftplib.Error, OSError) as exc:
                last_err = f"{server}: {exc}"
                logger.warning("WsprdaemonTarFtp: %s", last_err)
        return Outcome.retry_later(f"all ftp servers failed: {last_err}")
