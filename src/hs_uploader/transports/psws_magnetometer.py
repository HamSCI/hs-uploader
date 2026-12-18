"""PSWS dataset SFTP transport.

The single PSWS wire-protocol code path for every HamSCI client that
uploads daily PSWS datasets — magnetometer (a single ``OBS<date>.zip``),
GRAPE (a Digital RF ``OBS<date>T00-00/`` *directory* tree), and future
instruments.  Each ``Record.payload_path`` may point at **either**:

* a single file (e.g. a magnetometer ``OBS<date>T<HH:MM>.zip``) — sent
  with ``put`` + ``.part``-rename; or
* a directory tree (e.g. a GRAPE ``OBS<date>T00-00/`` dataset) — sent
  with a recursive ``mkdir``/``put`` walk (sorted, deterministic),
  mirroring the original ``hf_timestd.grape.uploader.SFTPUpload``.

After the data lands, the transport ``mkdir``'s a Grape-style trigger
directory so the server picks the dataset up for processing.

Source side: a ``FileTreeSource`` walking the dataset queue, each path
yielded as a ``Record`` with ``payload_path`` set.  For directory
datasets use ``match_dirs=True`` + ``retention="keep"`` (GRAPE keeps
datasets locally); for single-file zips ``delete_on_ack`` frees disk.

Trigger-directory convention — GRAPE (the default, matches the original
GRAPE uploader):

    trigger = f"c{dataset_name}_#{instrument_id}_#{timestamp}"

where ``dataset_name`` is the directory name (``OBS2026-05-12T00-00``)
or the zip's stem (``OBS2026-05-12T00:00``) and ``timestamp`` is ISO
compact with dashes (``2026-05-13T03-05``); the trigger is created in
the same directory the data went to.

Magnetometer (PSWS ``addMAG``, per Bill Engelke 2026-08-24): the zip
must land in the station's ``magData/`` subdirectory while the trigger
is created at the TOP level of the station home, named

    m{dataset_name}_#{instrument_id}_#{upload_time}

with colons kept in both timestamps — e.g.
``mOBS2026-08-11T00:00_#372_#2026-08-24T17:30`` (verified ingesting on
S000170).  Select it with ``remote_path="magData"``, ``trigger_path=""``,
``trigger_prefix="m"``, ``trigger_ts_colons=True``.

Note on verification: the transport runs two sftp sessions.  Session 1
puts the data, then runs ``ls -lna`` on every remote directory it sent into.
``-n`` makes sftp format the listing itself, so every entry carries its
path prefix on every OpenSSH version; ``-a`` shows the dotfiles the plan
may hold.
The transport compares that listing with what it sent (see
``psws_listing``): every file must stand at its sent size.  It records the
result in the watermark store whatever the verdict.  Only a verdict of
``arrived`` lets session 2 run, and session 2 does one thing: it creates
the trigger directory.  A missing or short file returns ``retry_later``
and no trigger exists, so PSWS never ingests a partial dataset.  sftp rc 0
alone no longer counts as delivered.

``reconcile`` runs a listing-only session over the last seven days of
recorded sends and stores a check verdict per dataset.  It reports only: it
never re-sends and never re-triggers.  ``ship()`` never calls it.  The daemon
runs it as a tick, at most once a day per PSWS pipeline, when that pipeline
holds no queued deliverable (``daemon.reconcile_tick``);
``hs-uploader reconcile`` runs the same check on demand.  Its listings use
``-ls`` (error-tolerant), so one vanished directory does not abort the
session; that dataset's files then read missing.

The trigger directory itself is never read back.  The PSWS server
*consumes* the trigger dir on ingest, so an ``ls -d <trigger>`` after the
upload is racy and yields false "verification failed" negatives (the bug
in the original ``SFTPUpload.verify()``).  The listing covers the data
directories only.
"""

from __future__ import annotations

import logging
import os
import posixpath
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Sequence

from ..core import BatchPolicy, Outcome, RecordBatch
from .psws_listing import (ListingVerdict, compare, parse_ls_l, remote_dirs,
                           tree_dirs)

logger = logging.getLogger(__name__)


# Default table this transport reads from.  Producers (mag-recorder's
# packager) emit Records with `table = "mag.daily_zip"` and
# `payload_path` set; the FileTreeSource convention is to leave
# `columns` empty since the data is bytes-on-disk.  GRAPE passes
# `table="grape.dataset"` via the constructor.
TABLE = "mag.daily_zip"


# ssh says WHY it failed on one line, usually not the last one.  Taking the
# tail of the output is what hid "Permission denied (publickey)" behind the
# transfer chatter that followed it.
_SFTP_DIAGNOSTICS = (
    "permission denied",
    "host key verification failed",
    "remote host identification has changed",
    "no such file or directory",
    "connection refused",
    "connection closed",
    "connection timed out",
    "could not resolve hostname",
    "disk quota exceeded",
    "no space left on device",
    "too many authentication failures",
    "operation not permitted",
    "broken pipe",
    "timed out",
    "not found on path",
)


def _diagnose(output: str) -> str:
    """The line that says WHY, else the tail.

    An auth refusal and a network blip both end rc=255; only the text tells
    them apart, and only if the text survives to the log.
    """
    lines = [ln.strip() for ln in output.splitlines() if ln.strip()]
    for ln in lines:
        low = ln.lower()
        if any(sig in low for sig in _SFTP_DIAGNOSTICS):
            return ln[:300]
    if lines:
        return " | ".join(lines)[-300:]
    return "(no output from sftp)"


class PswsMagnetometerSftp:
    """Upload daily ``OBS<date>T<HH:MM>.zip`` files to PSWS.

    Parameters
    ----------
    host
        PSWS SFTP server.  Defaults to ``pswsnetwork.eng.ua.edu``.
    instrument_id
        Per-instrument identifier registered with PSWS (e.g.
        ``"RM3100"``).  Goes into the trigger directory name.
    sftp_user
        PSWS station id (e.g. ``"S000082"``).  When unset the
        transport falls back to ``identity.station_id`` from the
        passed ``StationIdentity``.
    ssh_key_file
        Path to the private key registered on the PSWS portal.
        Defaults to ``identity.ssh_key_file`` (shared with the Grape
        upload path).
    remote_path
        Where on the server to ``put`` the dataset, relative to the
        login user's home (``""`` = the home itself).  Ensured with an
        error-tolerant ``mkdir`` before the transfer.
    trigger_path
        Where the trigger directory is mkdir'd.  ``None`` (default)
        means "same place as the data" (GRAPE); ``""`` means the top
        level of the station home (addMAG magnetometer convention).
    trigger_prefix
        Leading character(s) of the trigger name: ``"c"`` (GRAPE,
        default) or ``"m"`` (magnetometer).
    trigger_ts_colons
        Keep colons in the trigger's upload-time stamp
        (``2026-08-24T17:30``) instead of dashes (``2026-08-24T17-30``).
        addMAG expects colons; GRAPE expects dashes.
    bandwidth_limit_kbps
        Currently advisory — ``sftp -l`` accepts kbit/s but we
        don't pass it yet.  Wired through for future use.
    dry_run
        When set, log the sftp batch we *would* run and return
        ``Outcome.acked()`` without invoking sftp.  Use this during
        development (synthetic data, no real PSWS account) so the
        delete_on_ack source still flushes the queue without
        polluting the PSWS archive.
    """

    ACCEPTS = {TABLE: [1]}

    def __init__(
        self,
        *,
        instrument_id: str,
        host: str = "pswsnetwork.eng.ua.edu",
        sftp_user: Optional[str] = None,
        ssh_key_file: Optional[str] = None,
        remote_path: str = "",
        trigger_path: Optional[str] = None,
        trigger_prefix: str = "c",
        trigger_ts_colons: bool = False,
        table: str = TABLE,
        connect_timeout_sec: int = 10,
        xfer_timeout_sec: int = 3600,
        reconcile_timeout_sec: int = 300,
        bandwidth_limit_kbps: Optional[int] = None,
        dry_run: bool = False,
        name: Optional[str] = None,
    ):
        self.host = host
        self.instrument_id = instrument_id
        self.sftp_user_override = sftp_user
        self.ssh_key_override = ssh_key_file
        self.remote_path = remote_path.rstrip("/")
        self.trigger_path = (
            self.remote_path if trigger_path is None else trigger_path.rstrip("/")
        )
        self.trigger_prefix = trigger_prefix
        self.trigger_ts_colons = trigger_ts_colons
        self.table = table
        # Instance-level ACCEPTS so a GRAPE pipeline (table="grape.dataset")
        # and a magnetometer pipeline (default "mag.daily_zip") can share
        # this class with distinct watermark/source wiring.
        self.ACCEPTS = {table: [1]}
        self.connect_timeout_sec = connect_timeout_sec
        self.xfer_timeout_sec = xfer_timeout_sec
        # The listing-only reconcile session runs on the daemon's main loop,
        # so a hung one must not hold it for xfer_timeout_sec.
        self.reconcile_timeout_sec = reconcile_timeout_sec
        self.bandwidth_limit_kbps = bandwidth_limit_kbps
        self.dry_run = dry_run
        self.name = name or f"psws-sftp:{host}:{instrument_id}"
        # Set by ``build_entry`` to the watermark store; records each send.
        self.delivery_log = None
        # Set by ``build_entry`` to the manifest pipeline name, which the
        # backlog report, dead letters and ``reconcile --pipeline`` key on.
        self.delivery_pipeline: Optional[str] = None
        # Why the last reconcile listing failed; "" when it did not.
        self.last_reconcile_error = ""

    # ---- Transport protocol ------------------------------------------------

    def primary_table(self) -> str:
        return self.table

    def batch_policy(self) -> BatchPolicy:
        # One zip per ship() call.  Each upload is its own PSWS
        # dataset with its own trigger directory; batching multiple
        # would require multiple mkdir calls in one sftp session and
        # the cursor / partial-ack semantics get more complex than
        # the benefit is worth (one upload per day per station).
        return BatchPolicy(max_records=1)

    def ship(self, batch: RecordBatch, identity) -> Outcome:
        paths = [r.payload_path for r in batch.records if r.payload_path]
        if not paths:
            return Outcome.acked()  # nothing to ship; vacuously ok

        for zip_path in paths:
            outcome = self._upload_one(zip_path, identity)
            if not outcome.succeeded:
                return outcome
        return Outcome.acked()

    def serialize_for_retry(self, batch: RecordBatch, identity) -> bytes:
        # Datasets are bytes-on-disk and the FileTreeSource leaves them in
        # place until ack, so the retry blob is just the path — never the
        # payload itself (a GRAPE dataset is gigabytes).
        paths = [r.payload_path for r in batch.records if r.payload_path]
        return str(paths[0]).encode() if paths else b""

    def replay(self, payload_blob: bytes, identity) -> Outcome:
        # ``core._drain_deliverables`` retries through here and will not
        # drain the source while deliverables remain, so an outcome that
        # can never succeed wedges the whole pipeline.  Re-ship from the
        # recorded path; if it is gone (or was never recorded, as in
        # deliverables queued by older builds) say so permanently and let
        # the deliverable drain to dead-letter.
        if not payload_blob:
            return Outcome.permanent_failure(
                "no dataset path in retry blob (deliverable predates the "
                "path-carrying build); the source will re-ship if the "
                "dataset is still queued"
            )
        return self._upload_one(Path(payload_blob.decode()), identity)

    # ---- internals ---------------------------------------------------------

    def _sftp_user(self, identity) -> str:
        if self.sftp_user_override:
            return self.sftp_user_override
        if getattr(identity, "station_id", "").strip():
            return identity.station_id.strip()
        raise ValueError(
            "PswsMagnetometerSftp: no sftp_user and identity.station_id is empty"
        )

    def _ssh_key(self, identity) -> Optional[str]:
        if self.ssh_key_override:
            return self.ssh_key_override
        return getattr(identity, "ssh_key_file", None)

    def _upload_one(self, dataset_path: Path, identity) -> Outcome:
        if not dataset_path.exists():
            return Outcome.permanent_failure(
                f"dataset vanished before upload: {dataset_path}"
            )

        is_dir = dataset_path.is_dir()
        # Directory datasets (GRAPE) key the trigger off the dir name
        # (OBS2026-05-12T00-00); single-file datasets (mag zip) off the
        # file stem (OBS2026-05-12T00:00).
        dataset_name = dataset_path.name if is_dir else dataset_path.stem
        trigger = self._trigger_dir_name(dataset_name)

        try:
            user = self._sftp_user(identity)
        except ValueError as exc:
            return Outcome.permanent_failure(str(exc))

        # A non-home data directory (e.g. addMAG's magData/) is ensured
        # first; ``-mkdir`` tolerates "already exists".
        # One walk: the puts and the listing check share this snapshot.
        planned = self._planned_files(dataset_path, dataset_name)
        if not planned:
            # Ruling R12: nothing to send is not a failure.  No sftp, no
            # trigger, no delivery row.
            logger.warning(
                "empty dataset %s: nothing to send, not triggering",
                dataset_name,
            )
            return Outcome.acked()
        batch_lines = [f'-mkdir "{self.remote_path}"'] if self.remote_path else []
        if is_dir:
            batch_lines += self._dir_put_lines(dataset_path, dataset_name, planned)
        else:
            remote_zip = self._remote_path(dataset_path.name)
            batch_lines += [
                f'put "{dataset_path}" "{remote_zip}.part"',
                # SFTP rename fails when the destination exists, which
                # aborts the whole batch on any re-upload.  Clear it only
                # AFTER the new bytes have landed, error-tolerant so a
                # first upload (nothing to remove) still succeeds.
                f'-rm "{remote_zip}"',
                f'rename "{remote_zip}.part" "{remote_zip}"',
            ]
        # Session 1 ends with a strict listing of every directory we sent
        # into (it just made them; a failure there should fail the session).
        # A top-level dir is "", listed with a bare ``ls -lna``.
        dirs = remote_dirs(planned)
        batch_lines += self._ls_lines(dirs)
        batch_lines.append("quit")
        batch_input = ("\n".join(batch_lines) + "\n").encode()

        # ``-mkdir`` (leading dash) tells sftp's batch mode to ignore an
        # error for this line instead of aborting the whole batch, so a
        # re-upload / retry whose trigger dir already exists still
        # succeeds (rc=0).  Session 2 runs only after the listing agrees.
        trigger_input = (
            f'-mkdir "{self._trigger_remote_path(trigger)}"\nquit\n'
        ).encode()

        if self.dry_run:
            logger.info(
                "[dry-run] PswsDatasetSftp would upload %s (%s) as %s@%s "
                "with trigger %s",
                dataset_path, "dir" if is_dir else "file", user, self.host,
                trigger,
            )
            logger.debug("[dry-run] sftp batch:\n%s", batch_input.decode())
            logger.debug("[dry-run] trigger batch:\n%s", trigger_input.decode())
            return Outcome.acked()

        key = self._ssh_key(identity)
        sent_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        rc, output = self._run_sftp(user, key, batch_input)
        if rc == 0:
            result = compare(planned, parse_ls_l(output),
                             tree_dirs(dataset_name, dirs))
            self._record_delivery(dataset_name, planned, sent_at, result)
            if result.verdict != "arrived":
                reason = f"psws listing: {result.reason()}"
                logger.warning(
                    "PswsDatasetSftp: %s for %s", reason, dataset_name,
                )
                return Outcome.retry_later(reason)
            if result.extra:
                logger.info(
                    "PswsDatasetSftp: %d extra file(s) in %s (reported, left alone)",
                    len(result.extra), dataset_name,
                )
            rc, output = self._run_sftp(user, key, trigger_input)
            if rc == 0:
                logger.info(
                    "PswsDatasetSftp: uploaded %s -> %s@%s (trigger=%s)",
                    dataset_name, user, self.host, trigger,
                )
                return Outcome.acked()

        # rc != 0 -- log + retry_later.  We don't try to distinguish
        # "host key changed" or "network blip" from "permanent
        # rejection" here; the watermark retry policy bounds attempts
        # before falling into dead-letter.
        detail = _diagnose(output)
        logger.warning(
            "PswsDatasetSftp: sftp rc=%d for %s: %s",
            rc, dataset_name, detail,
        )
        return Outcome.retry_later(f"sftp rc={rc}: {detail}")

    @staticmethod
    def _ls_lines(dirs: Sequence[str], *, tolerant: bool = False) -> list[str]:
        """``ls -lna`` batch lines; the top-level dir ``""`` takes a bare
        ``ls -lna``.  ``-n`` forces client-side formatting, which puts the
        path prefix on every entry on every OpenSSH version; ``-a`` lists
        the dotfiles ``_planned_files`` may plan.  ``tolerant`` prefixes each
        line with ``-``: a missing directory then prints "Can't ls" and the
        batch goes on, where a strict ``ls`` aborts it with rc 1."""
        dash = "-" if tolerant else ""
        return [f'{dash}ls -lna "{d}"' if d else f"{dash}ls -lna" for d in dirs]

    def reconcile(
        self, identity, *, days: int = 7, now: Optional[datetime] = None
    ) -> Optional[list[tuple[str, ListingVerdict]]]:
        """Re-list the last ``days`` days of sends and record a check verdict.

        One sftp session lists every distinct directory of the stored
        deliveries; each dataset's stored (path, size) list is compared
        with that listing.  Reports only: it sends nothing, creates no
        trigger and changes no send's outcome.  Returns [] when there is
        nothing to check (no store, a store below version 4, a dry run, or
        no send in the window).  Returns None when the listing session
        failed; nothing is recorded then and ``last_reconcile_error`` holds
        the diagnosis.

        Days sent before the handoff checks shipped have no ``deliveries``
        rows, so it does not check them.  Run from the CLI, it belongs to the
        service user (hsupload), not root: root's ssh config may lack a
        station's ProxyCommand, and a root run can leave root-owned WAL
        files beside the store.
        """
        self.last_reconcile_error = ""
        log = self.delivery_log
        if self.dry_run or log is None or not getattr(
                log, "supports_deliveries", False):
            return []
        now = now or datetime.now(timezone.utc)
        fmt = "%Y-%m-%dT%H:%M:%SZ"
        pipeline = self.delivery_pipeline or self.name
        rows = log.deliveries(
            pipeline, (now - timedelta(days=days)).astimezone(timezone.utc).strftime(fmt)
        )
        if not rows:
            return []
        dirs = sorted({d for row in rows for d in remote_dirs(row.files)})
        # Error-tolerant: a directory PSWS removed must not abort the
        # session; its datasets' files then read missing.
        batch_input = (
            "\n".join(self._ls_lines(dirs, tolerant=True) + ["quit"]) + "\n"
        ).encode()
        user = self._sftp_user(identity)
        rc, output = self._run_sftp(
            user, self._ssh_key(identity), batch_input,
            timeout=self.reconcile_timeout_sec,
        )
        if rc != 0:
            self.last_reconcile_error = _diagnose(output)
            logger.warning(
                "PswsDatasetSftp: reconcile listing rc=%d: %s",
                rc, self.last_reconcile_error,
            )
            return None
        seen = parse_ls_l(output)
        checked_at = now.astimezone(timezone.utc).strftime(fmt)
        results: list[tuple[str, ListingVerdict]] = []
        for row in rows:
            result = compare(row.files, seen,
                             tree_dirs(row.dataset, remote_dirs(row.files)))
            log.record_check(
                pipeline=pipeline, dataset=row.dataset, checked_at=checked_at,
                check_verdict=result.verdict, detail=result.reason(),
            )
            results.append((row.dataset, result))
        return results

    def _planned_files(
        self, dataset_path: Path, dataset_name: str
    ) -> list[tuple[str, int]]:
        """(remote path, size) for each file this send puts on the server.

        The one planning function: it walks the dataset once, and the puts,
        the mkdirs and the listing check all derive from its result, so
        none can spell a path differently or see a later snapshot.
        """
        if not dataset_path.is_dir():
            return [(
                self._remote_path(dataset_path.name),
                dataset_path.stat().st_size,
            )]
        base = self._remote_path(dataset_name)
        plan: list[tuple[str, int]] = []
        for root, dirs, files in os.walk(dataset_path):
            dirs.sort()
            rel = os.path.relpath(root, dataset_path)
            remote_dir = base if rel == "." else f"{base}/{rel}"
            for f in sorted(files):
                plan.append(
                    (f"{remote_dir}/{f}", (Path(root) / f).stat().st_size)
                )
        return plan

    def _record_delivery(self, dataset_name, planned, sent_at, result) -> None:
        log = self.delivery_log
        if log is None:
            return
        try:
            log.record_delivery(
                # dest_id is what the orchestrator uses: the transport name.
                pipeline=self.delivery_pipeline or self.name,
                dataset=dataset_name,
                dest_id=self.name,
                files=planned,
                sent_at=sent_at,
                verdict=result.verdict,
                detail=result.reason(),
            )
        except Exception:  # a log failure must not fail a send
            logger.warning(
                "PswsDatasetSftp: could not record delivery of %s",
                dataset_name, exc_info=True,
            )

    def _dir_put_lines(
        self, local_path: Path, remote_name: str,
        planned: list[tuple[str, int]],
    ) -> list[str]:
        """``mkdir``/``put`` batch for a directory dataset, from the plan.

        Every ``-mkdir`` is the base dir or an ancestor of a planned file,
        sorted parents-first; empty subdirectories carry nothing to verify
        and are not created.  Paths are quoted so names with spaces are safe.
        """
        # ``-mkdir`` ignores "already exists" so re-uploads/retries don't
        # abort the batch; ``put`` stays strict so transfer errors surface.
        base = self._remote_path(remote_name)
        dirs = {base}
        for remote, _size in planned:
            d = posixpath.dirname(remote)
            while d != base and d.startswith(base + "/"):
                dirs.add(d)
                d = posixpath.dirname(d)
        lines = [f'-mkdir "{d}"' for d in sorted(dirs)]
        for remote, _size in planned:
            local = local_path / posixpath.relpath(remote, base)
            lines.append(f'put "{local}" "{remote}"')
        return lines

    def _remote_path(self, leaf: str) -> str:
        return f"{self.remote_path}/{leaf}" if self.remote_path else leaf

    def _trigger_remote_path(self, trigger: str) -> str:
        return f"{self.trigger_path}/{trigger}" if self.trigger_path else trigger

    def _trigger_dir_name(self, dataset_name: str) -> str:
        # GRAPE (default): match hf-timestd's Grape SFTPUpload.upload()
        # exactly — dashes in the upload-time stamp.  addMAG: colons.
        fmt = "%Y-%m-%dT%H:%M" if self.trigger_ts_colons else "%Y-%m-%dT%H-%M"
        ts = datetime.now(timezone.utc).strftime(fmt)
        return f"{self.trigger_prefix}{dataset_name}_#{self.instrument_id}_#{ts}"

    def _run_sftp(
        self,
        user: str,
        ssh_key: Optional[str],
        batch_input: bytes,
        timeout: Optional[float] = None,
    ) -> tuple[int, str]:
        if timeout is None:
            timeout = self.xfer_timeout_sec
        cmd = [
            "sftp",
            "-b", "-",
            # ⛔ NOT -q.  `sftp -q` disables the progress meter AND every
            # warning and diagnostic ssh would have printed, so a server
            # REFUSING THE KEY reads in the journal exactly like a network
            # blip: "Connection closed", rc=255, no reason.  Measured on
            # AC0G/B4 2026-10-26..27 — PSWS refused S000170's key for 24 h,
            # 993 retries and 82 dead letters, and "Permission denied
            # (publickey)" never once reached the log.  LogLevel=ERROR keeps
            # the diagnosis without the per-file chatter.
            "-o", "LogLevel=ERROR",
            "-o", "BatchMode=yes",
            "-o", f"ConnectTimeout={self.connect_timeout_sec}",
            # A dead link shows within ~45 s instead of hanging to timeout.
            "-o", "ServerAliveInterval=15",
            "-o", "ServerAliveCountMax=3",
            "-o", "StrictHostKeyChecking=accept-new",
        ]
        if ssh_key:
            cmd += ["-i", ssh_key]
        if self.bandwidth_limit_kbps is not None:
            cmd += ["-l", str(self.bandwidth_limit_kbps)]
        cmd.append(f"{user}@{self.host}")

        try:
            result = subprocess.run(
                cmd,
                input=batch_input,
                capture_output=True,
                timeout=timeout,
            )
            output = (result.stdout + result.stderr).decode(errors="replace")
            return result.returncode, output
        except subprocess.TimeoutExpired:
            return 1, f"sftp timed out after {timeout}s"
        except FileNotFoundError:
            return 1, "sftp binary not found on PATH"


# Canonical generic name — this transport handles any PSWS dataset
# (single-file or directory).  ``PswsMagnetometerSftp`` is retained as a
# back-compat alias for existing importers (mag-recorder).
PswsDatasetSftp = PswsMagnetometerSftp
