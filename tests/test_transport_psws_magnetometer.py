"""PswsMagnetometerSftp tests — no network; subprocess.run is mocked."""

from __future__ import annotations

import posixpath
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from hs_uploader import StationIdentity
from hs_uploader.core import Record, RecordBatch
from hs_uploader.transports.psws_magnetometer import (
    PswsMagnetometerSftp,
    TABLE,
)


def _ident(station_id="S000082", key="/etc/hs-uploader/keys/id_ed25519"):
    return StationIdentity(
        call="AC0G", grid="EM38ww",
        station_id=station_id, ssh_key_file=key,
    )


def _zip_record(tmp_path: Path, date: str = "2026-05-12") -> tuple[Path, Record]:
    z = tmp_path / f"OBS{date}T00:00.zip"
    z.write_bytes(b"PK\x03\x04 ... fake zip body ...")
    rec = Record(
        table=TABLE,
        time=datetime.now(tz=timezone.utc),
        columns={},
        payload_path=z,
    )
    return z, rec


# ---- pure helpers / accessors ------------------------------------------------


def test_accepts_only_mag_daily_zip():
    t = PswsMagnetometerSftp(instrument_id="RM3100")
    assert t.ACCEPTS == {"mag.daily_zip": [1]}
    assert t.primary_table() == "mag.daily_zip"


def test_batch_policy_is_single_record():
    t = PswsMagnetometerSftp(instrument_id="RM3100")
    assert t.batch_policy().max_records == 1


def test_trigger_dir_name_shape():
    t = PswsMagnetometerSftp(instrument_id="RM3100")
    name = t._trigger_dir_name("OBS2026-05-12T00:00")
    # c<dataset>_#<instrument>_#<ts-with-dashes-not-colons>
    assert name.startswith("cOBS2026-05-12T00:00_#RM3100_#")
    ts_part = name.rsplit("_#", 1)[-1]
    # ISO compact: YYYY-MM-DDTHH-MM
    assert re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}-\d{2}$", ts_part), ts_part


def test_sftp_user_falls_back_to_identity_station_id():
    t = PswsMagnetometerSftp(instrument_id="RM3100")
    assert t._sftp_user(_ident("S000082")) == "S000082"


def test_sftp_user_override_wins():
    t = PswsMagnetometerSftp(instrument_id="RM3100", sftp_user="S111111")
    assert t._sftp_user(_ident("S000082")) == "S111111"


def test_sftp_user_missing_raises():
    t = PswsMagnetometerSftp(instrument_id="RM3100")
    with pytest.raises(ValueError, match="station_id is empty"):
        t._sftp_user(_ident(station_id=""))


def test_ssh_key_falls_back_to_identity():
    t = PswsMagnetometerSftp(instrument_id="RM3100")
    ident = _ident(key="/path/to/key")
    assert t._ssh_key(ident) == "/path/to/key"


def test_ssh_key_override_wins():
    t = PswsMagnetometerSftp(
        instrument_id="RM3100",
        ssh_key_file="/override/key",
    )
    ident = _ident(key="/identity/key")
    assert t._ssh_key(ident) == "/override/key"


# ---- ship() dry-run path -----------------------------------------------------


def test_dry_run_returns_acked_without_calling_sftp(tmp_path, caplog):
    z, rec = _zip_record(tmp_path)
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = PswsMagnetometerSftp(instrument_id="RM3100", dry_run=True)

    with patch("subprocess.run") as run_mock, caplog.at_level("INFO"):
        outcome = t.ship(batch, _ident())

    assert outcome.kind == "acked"
    run_mock.assert_not_called()
    assert any("[dry-run]" in r.message and "would upload" in r.message
               for r in caplog.records)


def test_empty_batch_acked():
    t = PswsMagnetometerSftp(instrument_id="RM3100", dry_run=True)
    outcome = t.ship(RecordBatch(records=[], cursor_after=b""), _ident())
    assert outcome.kind == "acked"


# ---- ship() live (mocked subprocess) -----------------------------------------


def _run_ok(*args, **kwargs):
    res = MagicMock()
    res.returncode = 0
    res.stdout = b""
    res.stderr = b""
    return res


def _run_fail(*args, **kwargs):
    res = MagicMock()
    res.returncode = 2
    res.stdout = b""
    res.stderr = b"Permission denied (publickey).\n"
    return res


# ---- fake sftp that answers ``ls -lna`` from a remote dict --------------------


class FakeSftp:
    """Stands in for ``subprocess.run``.  Keeps ``remote`` (path -> size)
    and ``dirs`` (directories that exist): ``put`` writes a file and its
    parent dirs, ``mkdir`` makes a dir, ``-rm`` and ``rename`` change files,
    ``ls -lna`` lists them as OpenSSH 10 does (``sftp>`` echo, a path prefix
    on every entry).  A plain ``ls`` without ``-lna`` raises: the transport
    must always ask for client-side formatting.  A strict ``ls`` of a missing
    directory prints sftp's "Can't ls" line and ABORTS the batch (rc 1, later
    lines not run); ``-ls`` prints the same line and goes on.
    ``drop`` names remote paths that never land; ``shrink`` maps a remote
    path to the size that lands instead.  ``fail_call`` is a 1-based call
    number that returns rc 2."""

    def __init__(self, drop=(), shrink=None, fail_call=None):
        self.remote = {}
        self.dirs = {""}
        self.drop = set(drop)
        self.shrink = dict(shrink or {})
        self.fail_call = fail_call
        self.inputs = []
        self.argvs = []

    @property
    def triggers(self):
        return [l for body in self.inputs for l in body.splitlines()
                if re.match(r'-mkdir "[^"]*[cm]OBS[^"]*_#', l)]

    def remove_tree(self, d):
        """Delete directory ``d`` and everything under it, as PSWS might."""
        self.dirs = {x for x in self.dirs if x != d and not x.startswith(d + "/")}
        self.remote = {p: s for p, s in self.remote.items()
                       if not p.startswith(d + "/")}

    def _add_parents(self, path):
        d = posixpath.dirname(path)
        while d:
            self.dirs.add(d)
            d = posixpath.dirname(d)

    def __call__(self, argv, **kw):
        body = kw["input"].decode()
        self.argvs.append(argv)
        self.inputs.append(body)
        res = MagicMock()
        res.stderr = b""
        if self.fail_call == len(self.inputs):
            res.returncode = 2
            res.stdout = b""
            res.stderr = b"Permission denied (publickey).\n"
            return res
        out = []
        rc = 0
        for raw in body.splitlines():
            out.append(f"sftp> {raw}")
            tolerant = raw.startswith("-")
            line = raw.lstrip("-")
            m = re.match(r'mkdir "([^"]*)"$', line)
            if m:
                self.dirs.add(m.group(1))
                self._add_parents(m.group(1))
                continue
            m = re.match(r'put "([^"]*)" "([^"]*)"$', line)
            if m:
                dest = m.group(2)
                key = dest.removesuffix(".part")
                if key not in self.drop:
                    size = Path(m.group(1)).stat().st_size
                    self.remote[dest] = self.shrink.get(key, size)
                    self._add_parents(dest)
                continue
            m = re.match(r'rm "([^"]*)"$', line)
            if m:
                self.remote.pop(m.group(1), None)
                continue
            m = re.match(r'rename "([^"]*)" "([^"]*)"$', line)
            if m:
                if m.group(1) in self.remote:
                    self.remote[m.group(2)] = self.remote.pop(m.group(1))
                continue
            if line.startswith("ls"):
                m = re.match(r'ls -lna(?: "([^"]*)")?$', line)
                if not m:
                    raise AssertionError(f"listing without -lna: {raw!r}")
                d = m.group(1) or ""
                if d not in self.dirs:
                    out.append(f'Can\'t ls: "/S000418/{d}" not found')
                    if tolerant:
                        continue
                    rc = 1
                    break
                prefix = f"{d}/" if d else ""
                out.append(f"drwxr-xr-x    ? 9032     1020           53 "
                           f"Dec 16 20:16 {prefix}.")
                for sub in sorted(self.dirs):
                    if sub and posixpath.dirname(sub) == d:
                        out.append(f"drwxr-xr-x    ? 9032     1020           90 "
                                   f"Dec 16 20:16 {sub}")
                for path, size in sorted(self.remote.items()):
                    if posixpath.dirname(path) == d:
                        out.append(f"-rwxr-xr-x    ? 9032     1020 {size:>12} "
                                   f"Dec 16 20:16 {path}")
        res.returncode = rc
        res.stdout = ("\n".join(out) + "\n").encode()
        return res


def test_ship_invokes_sftp_with_expected_argv(tmp_path):
    z, rec = _zip_record(tmp_path)
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = PswsMagnetometerSftp(instrument_id="RM3100")

    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake) as run_mock:
        outcome = t.ship(batch, _ident())

    assert outcome.kind == "acked"
    assert run_mock.call_count == 2
    args, kwargs = run_mock.call_args  # call 2: the trigger
    argv = args[0]
    assert argv[0] == "sftp"
    assert "BatchMode=yes" in argv
    assert "-i" in argv and "/etc/hs-uploader/keys/id_ed25519" in argv
    assert argv[-1] == "S000082@pswsnetwork.eng.ua.edu"


def test_ship_sftp_batch_input_has_put_rename_mkdir(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-05-12")
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = PswsMagnetometerSftp(instrument_id="RM3100")

    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        t.ship(batch, _ident())

    # Session 1: put .part, rename to final, list.  Session 2: the trigger.
    body, trig = fake.inputs
    assert 'put "' in body and '.part"' in body
    assert 'rename "' in body and "OBS2026-05-12T00:00.zip" in body
    assert "mkdir" not in body
    assert trig.startswith('-mkdir "cOBS2026-05-12T00:00_#RM3100_#')
    assert body.rstrip().endswith("quit") and trig.rstrip().endswith("quit")


def test_ship_failure_returns_retry_later(tmp_path):
    z, rec = _zip_record(tmp_path)
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = PswsMagnetometerSftp(instrument_id="RM3100")

    with patch("subprocess.run", side_effect=_run_fail):
        outcome = t.ship(batch, _ident())

    assert outcome.kind == "retry_later"
    assert "rc=2" in outcome.reason


def test_ship_missing_zip_permanent_failure(tmp_path):
    """payload_path got deleted between source-emit and ship()."""
    rec = Record(
        table=TABLE,
        time=datetime.now(tz=timezone.utc),
        columns={},
        payload_path=tmp_path / "OBS-nowhere.zip",  # does not exist
    )
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = PswsMagnetometerSftp(instrument_id="RM3100", dry_run=True)

    outcome = t.ship(batch, _ident())
    assert outcome.kind == "permanent"


def test_ship_no_station_id_permanent_failure(tmp_path):
    z, rec = _zip_record(tmp_path)
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = PswsMagnetometerSftp(instrument_id="RM3100", dry_run=True)
    # identity.station_id is "" and no override -> permanent failure
    outcome = t.ship(batch, _ident(station_id=""))
    assert outcome.kind == "permanent"
    assert "station_id" in outcome.reason


# ---- registration ------------------------------------------------------------


def test_transport_exported_from_transports_package():
    from hs_uploader.transports import PswsMagnetometerSftp as exported
    assert exported is PswsMagnetometerSftp


# ---- directory datasets (GRAPE) ---------------------------------------------


def _grape_dataset(tmp_path: Path, date: str = "2026-06-28") -> tuple[Path, Record]:
    """A GRAPE OBS<date>T00-00/ dataset directory (ch0/ + gap_summary.json)."""
    ds = tmp_path / f"OBS{date}T00-00"
    (ds / "ch0").mkdir(parents=True)
    (ds / "ch0" / "data@0.bin").write_bytes(b"\x00\x01\x02\x03")
    (ds / "ch0" / "drf_properties.h5").write_bytes(b"h5")
    (ds / "gap_summary.json").write_text("{}")
    rec = Record(
        table="grape.dataset",
        time=datetime.now(tz=timezone.utc),
        columns={},
        payload_path=ds,
    )
    return ds, rec


def test_custom_table_and_alias():
    from hs_uploader.transports.psws_magnetometer import PswsDatasetSftp
    assert PswsDatasetSftp is PswsMagnetometerSftp
    t = PswsDatasetSftp(instrument_id="367", table="grape.dataset")
    assert t.ACCEPTS == {"grape.dataset": [1]}
    assert t.primary_table() == "grape.dataset"


def test_dir_trigger_keys_off_directory_name(tmp_path):
    ds, _ = _grape_dataset(tmp_path)
    t = PswsMagnetometerSftp(instrument_id="367", table="grape.dataset")
    name = t._trigger_dir_name(ds.name)
    assert name.startswith("cOBS2026-06-28T00-00_#367_#")


def test_dir_upload_batch_has_recursive_mkdir_put_then_trigger(tmp_path):
    ds, rec = _grape_dataset(tmp_path, date="2026-06-28")
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = PswsMagnetometerSftp(instrument_id="367", table="grape.dataset")

    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        outcome = t.ship(batch, _ident())

    assert outcome.kind == "acked"
    body = fake.inputs[0]
    lines = body.splitlines()
    # Top-level dataset dir is created first, then the ch0 subdir, then puts.
    assert lines[0] == '-mkdir "OBS2026-06-28T00-00"'  # error-tolerant mkdir
    assert '-mkdir "OBS2026-06-28T00-00/ch0"' in body
    assert 'put "' in body and '/ch0/data@0.bin" "OBS2026-06-28T00-00/ch0/data@0.bin"' in body
    assert 'put "' in body and 'gap_summary.json" "OBS2026-06-28T00-00/gap_summary.json"' in body
    # Session 1 lists each remote dir after the puts and holds no trigger;
    # the trigger is alone in session 2.  The trigger dir is never listed.
    put_idx = max(i for i, l in enumerate(lines) if l.startswith('put "'))
    ls_lines = [l for l in lines if l.startswith("ls -l")]
    assert ls_lines == ['ls -lna "OBS2026-06-28T00-00"',
                        'ls -lna "OBS2026-06-28T00-00/ch0"']
    assert min(i for i, l in enumerate(lines) if l.startswith("ls -l")) > put_idx
    assert 'cOBS' not in body
    assert lines[-1] == "quit"
    trig_lines = fake.inputs[1].splitlines()
    assert len(trig_lines) == 2 and trig_lines[1] == "quit"
    assert trig_lines[0].startswith('-mkdir "cOBS2026-06-28T00-00_#367_#')


def test_dir_upload_failure_retry_later(tmp_path):
    ds, rec = _grape_dataset(tmp_path)
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = PswsMagnetometerSftp(instrument_id="367", table="grape.dataset")
    with patch("subprocess.run", side_effect=_run_fail):
        outcome = t.ship(batch, _ident())
    assert outcome.kind == "retry_later"


# ---- PSWS magnetometer convention (Bill Engelke, 2026-08-24) ----------------
#
# addMAG ingests magnetometer datasets only when (a) the zip lands in the
# station's ``magData/`` subdirectory and (b) the trigger directory is
# created at the TOP level of the station home, named
# ``m<dataset>_#<instrument>_#<upload-time>`` with colons kept in both
# timestamps — verified by his hand-made trigger
# ``mOBS2026-08-11T00:00_#372_#2026-08-24T17:30`` on S000170.
# GRAPE keeps the ``c…`` / dashes / same-directory convention, so all of
# this is opt-in per transport.


def _mag_transport(**kw):
    base = dict(
        instrument_id="372",
        remote_path="magData",
        trigger_path="",
        trigger_prefix="m",
        trigger_ts_colons=True,
    )
    base.update(kw)
    return PswsMagnetometerSftp(**base)


def test_mag_trigger_name_follows_addmag_convention():
    t = _mag_transport()
    name = t._trigger_dir_name("OBS2026-08-11T00:00")
    assert re.match(
        r"^mOBS2026-08-11T00:00_#372_#\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$", name
    ), name


def test_mag_zip_lands_in_magdata_and_trigger_at_top_level(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = _mag_transport()

    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        assert t.ship(batch, _ident("S000170")).kind == "acked"

    lines = fake.inputs[0].splitlines()
    # The data subdirectory is ensured (error-tolerant) before the put.
    assert lines[0] == '-mkdir "magData"'
    assert any(l.startswith('put "') and
               l.endswith('"magData/OBS2026-08-11T00:00.zip.part"') for l in lines)
    assert 'rename "magData/OBS2026-08-11T00:00.zip.part" "magData/OBS2026-08-11T00:00.zip"' in lines
    # Trigger is NOT under magData/ — top level of the station home.
    assert 'ls -lna "magData"' in lines
    assert not [l for l in lines if "mOBS" in l]  # trigger waits for session 2
    assert lines[-1] == "quit"
    trig = fake.inputs[1].splitlines()
    assert trig[0].startswith('-mkdir "mOBS2026-08-11T00:00_#372_#')
    assert "magData/mOBS" not in "".join(fake.inputs)


def test_trigger_path_defaults_to_remote_path_for_grape_back_compat(tmp_path):
    """No trigger_path given -> trigger goes where the data goes (old behavior)."""
    z, rec = _zip_record(tmp_path, date="2026-05-12")
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = PswsMagnetometerSftp(instrument_id="RM3100", remote_path="incoming")

    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        t.ship(batch, _ident())

    body = "".join(fake.inputs)
    assert '-mkdir "incoming/cOBS2026-05-12T00:00_#RM3100_#' in body


def test_default_convention_unchanged():
    """GRAPE relies on c-prefix + dashed upload time + no subdirectory."""
    t = PswsMagnetometerSftp(instrument_id="171", table="grape.dataset")
    name = t._trigger_dir_name("OBS2026-08-11T00-00")
    assert re.match(r"^cOBS2026-08-11T00-00_#171_#\d{4}-\d{2}-\d{2}T\d{2}-\d{2}$", name)
    assert t.remote_path == "" and t.trigger_path == ""


def test_rename_is_preceded_by_error_tolerant_rm(tmp_path):
    """SFTP ``rename`` fails when the destination exists, so a re-upload of
    a dataset already on the server aborts the batch (rc=1) — seen live on
    S000170 after PSWS moved our zips into magData/.  Clear the destination
    first with an error-tolerant ``-rm``."""
    z, rec = _zip_record(tmp_path, date="2026-08-22")
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = _mag_transport()

    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        t.ship(batch, _ident("S000170"))

    lines = fake.inputs[0].splitlines()
    dest = "magData/OBS2026-08-22T00:00.zip"
    rm_idx = lines.index(f'-rm "{dest}"')
    ren_idx = lines.index(f'rename "{dest}.part" "{dest}"')
    put_idx = next(i for i, l in enumerate(lines) if l.startswith('put "'))
    # rm must come after the upload (so a failed transfer never destroys the
    # server's copy) and immediately before the rename.
    assert put_idx < rm_idx < ren_idx


# ---- retry path (deliverables) ----------------------------------------------
#
# core._drain_deliverables() calls transport.replay() for every queued
# deliverable, and refuses to drain the source while any remain.  A replay
# that can never succeed therefore wedges the pipeline permanently — seen
# live on B4: "mag-psws: destination failing ... deferring" every pump, no
# sftp attempt at all.  Retry must re-ship the dataset from its path.


def test_serialize_for_retry_carries_the_dataset_path(tmp_path):
    z, rec = _zip_record(tmp_path)
    batch = RecordBatch(records=[rec], cursor_after=b"")
    t = _mag_transport()
    assert t.serialize_for_retry(batch, _ident()).decode() == str(z)


def test_replay_reships_the_dataset(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-22")
    t = _mag_transport()

    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        outcome = t.replay(str(z).encode(), _ident("S000170"))

    assert outcome.kind == "acked"
    assert 'magData/OBS2026-08-22T00:00.zip.part' in fake.inputs[0]


def test_replay_of_vanished_dataset_is_permanent(tmp_path):
    t = _mag_transport()
    outcome = t.replay(str(tmp_path / "gone.zip").encode(), _ident("S000170"))
    assert outcome.kind == "permanent"


def test_replay_without_a_path_is_permanent_not_an_endless_retry(tmp_path):
    """Deliverables enqueued by the old empty-blob build must drain, not spin."""
    t = _mag_transport()
    outcome = t.replay(b"", _ident("S000170"))
    assert outcome.kind == "permanent"


# ---- listing check before the trigger ----------------------------------------


def _send(t, rec, ident=None):
    return t.ship(RecordBatch(records=[rec], cursor_after=b""), ident or _ident())


def test_ship_lists_then_triggers_in_second_session(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        outcome = _send(t, rec)
    assert outcome.kind == "acked"
    assert len(fake.inputs) == 2
    s1, s2 = fake.inputs[0].splitlines(), fake.inputs[1].splitlines()
    assert s1.count('ls -lna "magData"') == 1
    assert not [l for l in s1 if "mOBS" in l]
    assert s2[0].startswith('-mkdir "mOBS2026-08-11T00:00_#372_#')
    assert s2[1:] == ["quit"]


def test_top_level_file_lists_with_bare_ls_lna(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = PswsMagnetometerSftp(instrument_id="372")  # no remote_path
    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        outcome = _send(t, rec)
    assert outcome.kind == "acked"
    assert "ls -lna" in fake.inputs[0].splitlines()


def test_missing_file_returns_retry_later_without_trigger(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    fake = FakeSftp(drop={"magData/OBS2026-08-11T00:00.zip"})
    with patch("subprocess.run", side_effect=fake):
        outcome = _send(t, rec)
    assert outcome.kind == "retry_later"
    assert outcome.reason.startswith("psws listing: missing")
    assert len(fake.inputs) == 1
    assert fake.triggers == []


def test_short_file_returns_retry_later_without_trigger(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    fake = FakeSftp(shrink={"magData/OBS2026-08-11T00:00.zip": 3})
    with patch("subprocess.run", side_effect=fake):
        outcome = _send(t, rec)
    assert outcome.kind == "retry_later"
    assert outcome.reason.startswith("psws listing: ")
    assert "short 1" in outcome.reason
    assert len(fake.inputs) == 1
    assert fake.triggers == []


def test_trigger_failure_retries_and_triggers_once(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    fake = FakeSftp(fail_call=2)
    with patch("subprocess.run", side_effect=fake):
        outcome = _send(t, rec)
    assert outcome.kind == "retry_later"
    assert "rc=2" in outcome.reason
    # Replay with both sessions OK: the replayed send holds one trigger.
    fake2 = FakeSftp()
    with patch("subprocess.run", side_effect=fake2):
        assert t.replay(str(z).encode(), _ident()).kind == "acked"
    assert len(fake2.triggers) == 1


def test_extra_remote_file_does_not_block_the_trigger(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    fake = FakeSftp()
    fake.remote["magData/stray.zip"] = 9
    with patch("subprocess.run", side_effect=fake):
        outcome = _send(t, rec)
    assert outcome.kind == "acked"
    assert len(fake.triggers) == 1


def _store(tmp_path):
    from hs_uploader.watermark.sqlite import SqliteWatermarkStore
    return SqliteWatermarkStore(tmp_path / "wm.db")


def test_ship_records_delivery_with_sizes(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    t.delivery_log = store = _store(tmp_path)
    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        assert _send(t, rec).kind == "acked"
    rows = store.deliveries(t.name, "")
    assert len(rows) == 1
    row = rows[0]
    assert row.files == [("magData/OBS2026-08-11T00:00.zip", z.stat().st_size)]
    assert row.verdict == "arrived"
    assert row.dataset == "OBS2026-08-11T00:00"
    assert row.dest_id == t.name
    assert re.match(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$", row.sent_at)


def test_missing_file_is_recorded_as_missing(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    t.delivery_log = store = _store(tmp_path)
    fake = FakeSftp(drop={"magData/OBS2026-08-11T00:00.zip"})
    with patch("subprocess.run", side_effect=fake):
        _send(t, rec)
    assert [r.verdict for r in store.deliveries(t.name, "")] == ["missing"]


def test_ship_on_v3_store_still_acks(tmp_path):
    from test_watermark_sqlite import _make_v3
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    t.delivery_log = store = _store(tmp_path)
    _make_v3(store)
    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        outcome = _send(t, rec)
    assert outcome.kind == "acked"
    assert store.deliveries(t.name, "") == []


def test_build_entry_hands_the_store_to_the_transport(tmp_path):
    from hs_uploader.pipeline_factory import build_entry
    store = _store(tmp_path)
    entry = {
        "name": "mag-psws",
        "source": {"type": "filetree", "root": str(tmp_path),
                   "pattern": "*.zip", "table": TABLE},
        "transport": {"type": "psws_dataset", "instrument_id": "372"},
    }
    pipe = build_entry(entry, base_identity={}, watermark=store)
    assert pipe.transport.delivery_log is store
    assert pipe.transport.delivery_pipeline == "mag-psws"


def test_built_pipeline_records_delivery_under_manifest_name(tmp_path):
    from hs_uploader.pipeline_factory import build_entry
    store = _store(tmp_path)
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    entry = {
        "name": "mag-psws",
        "source": {"type": "filetree", "root": str(tmp_path),
                   "pattern": "*.zip", "table": TABLE},
        "transport": {"type": "psws_dataset", "instrument_id": "372",
                      "remote_path": "magData", "trigger_path": ""},
    }
    pipe = build_entry(entry, base_identity={}, watermark=store)
    with patch("subprocess.run", side_effect=FakeSftp()):
        assert _send(pipe.transport, rec).kind == "acked"
    rows = store.deliveries("mag-psws", "")
    assert len(rows) == 1 and rows[0].dest_id == pipe.transport.name


def test_empty_dataset_acks_without_sftp_trigger_or_delivery(tmp_path, caplog):
    # Ruling R12: nothing to send is not a failure; warn and move on.
    ds = tmp_path / "OBS2026-06-28T00-00"
    ds.mkdir()
    rec = Record(table="grape.dataset", time=datetime.now(tz=timezone.utc),
                 columns={}, payload_path=ds)
    t = PswsMagnetometerSftp(instrument_id="367", table="grape.dataset")
    t.delivery_log = store = _store(tmp_path)
    fake = FakeSftp()
    with caplog.at_level("WARNING"), patch("subprocess.run", side_effect=fake):
        outcome = _send(t, rec)
    assert outcome.kind == "acked"
    assert fake.inputs == []
    assert store.deliveries(t.name, "") == []
    assert ("empty dataset OBS2026-06-28T00-00: nothing to send, "
            "not triggering") in caplog.text
    assert any(r.levelname == "WARNING" for r in caplog.records)


def test_arrived_then_failed_trigger_keeps_the_delivery_row(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    t.delivery_log = store = _store(tmp_path)
    fake = FakeSftp(fail_call=2)
    with patch("subprocess.run", side_effect=fake):
        assert _send(t, rec).kind == "retry_later"
    rows = store.deliveries(t.name, "")
    assert [r.verdict for r in rows] == ["arrived"]


def test_dir_dataset_missing_subdir_file_is_named(tmp_path):
    ds, rec = _grape_dataset(tmp_path)
    t = PswsMagnetometerSftp(instrument_id="367", table="grape.dataset")
    gone = "OBS2026-06-28T00-00/ch0/data@0.bin"
    fake = FakeSftp(drop={gone})
    with patch("subprocess.run", side_effect=fake):
        outcome = _send(t, rec)
    assert outcome.kind == "retry_later"
    assert outcome.reason.startswith("psws listing: missing 1")
    assert gone in outcome.reason
    assert fake.triggers == []


def test_persistent_missing_dead_letters(tmp_path):
    import time
    from hs_uploader.core import Pipeline, RetryPolicy, Uploader
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    store = _store(tmp_path)
    t = _mag_transport()
    t.delivery_log = store

    class OneZip:
        def source_id(self): return "psws-test"
        def health(self): return "ok"
        def iter_batches(self, cursor, limit):
            if cursor < b"1":
                yield RecordBatch(records=(rec,), cursor_after=b"1")
        def commit(self, token): return None

    pipe = Pipeline(name="mag-psws", source=OneZip(), transport=t,
                    watermark=store, identity=_ident(),
                    retry=RetryPolicy(base=1.0, cap_sec=1.0, max_attempts=2))
    fake = FakeSftp(drop={"magData/OBS2026-08-11T00:00.zip"})
    with patch("subprocess.run", side_effect=fake):
        Uploader([pipe]).pump()
        clock = [time.time() + 86_400.0]
        up = Uploader([pipe], now_fn=lambda: clock[0])
        for _ in range(6):
            if store.dead_letter_count():
                break  # the source would re-offer the record after this
            clock[0] += 3600.0
            up.pump()
    assert store.dead_letter_count() == 1
    row = store._conn.execute("SELECT final_error FROM dead_letter").fetchone()
    assert row[0].startswith("psws listing: missing")
    assert fake.triggers == []


# ---- reconcile: re-list stored deliveries, report only -----------------------


def _sent(tmp_path, date="2026-08-11"):
    """Send one zip with a store attached; return (transport, store, fake, zip)."""
    z, rec = _zip_record(tmp_path, date=date)
    t = _mag_transport()
    t.delivery_log = store = _store(tmp_path)
    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        assert _send(t, rec).kind == "acked"
    return t, store, fake, z


def test_reconcile_uses_stored_sizes_after_local_delete(tmp_path):
    t, store, fake, z = _sent(tmp_path)
    z.unlink()
    with patch("subprocess.run", side_effect=fake):
        got = t.reconcile(_ident())
    assert [(d, v.verdict) for d, v in got] == [("OBS2026-08-11T00:00", "arrived")]
    row = store.deliveries(t.name, "")[0]
    assert row.check_verdict == "arrived"
    assert re.match(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$", row.checked_at)


def test_reconcile_reports_later_loss_without_resend(tmp_path):
    t, store, fake, z = _sent(tmp_path)
    fake.remote.clear()
    before = len(fake.inputs)
    with patch("subprocess.run", side_effect=fake):
        got = t.reconcile(_ident())
    assert [v.verdict for _d, v in got] == ["missing"]
    assert store.deliveries(t.name, "")[0].check_verdict == "missing"
    assert len(fake.inputs) == before + 1
    body = fake.inputs[-1]
    assert "put " not in body and "mkdir" not in body and "rename" not in body
    assert '-ls -lna "magData"' in body


def test_reconcile_skips_older_than_days(tmp_path):
    t, store, fake, z = _sent(tmp_path)
    later = datetime.now(timezone.utc) + timedelta(days=30)
    before = len(fake.inputs)
    checked = store.deliveries(t.name, "")[0].checked_at
    with patch("subprocess.run", side_effect=fake):
        assert t.reconcile(_ident(), days=7, now=later) == []
    assert len(fake.inputs) == before
    assert store.deliveries(t.name, "")[0].checked_at == checked


def test_reconcile_without_store_or_on_v3_does_nothing(tmp_path):
    from test_watermark_sqlite import _make_v3
    t = _mag_transport()
    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        assert t.reconcile(_ident()) == []
        t.delivery_log = store = _store(tmp_path)
        _make_v3(store)
        assert t.reconcile(_ident()) == []
    assert fake.inputs == []


def test_reconcile_session_failure_records_nothing(tmp_path):
    t, store, fake, z = _sent(tmp_path)
    with patch("subprocess.run", side_effect=fake):
        t.reconcile(_ident())  # a first check records arrived
    fake.fail_call = len(fake.inputs) + 1
    fake.remote.clear()  # a recorded check would now read missing
    with patch("subprocess.run", side_effect=fake):
        assert t.reconcile(_ident()) is None
    assert "publickey" in t.last_reconcile_error
    assert store.deliveries(t.name, "")[0].check_verdict == "arrived"


def test_reconcile_dry_run_sends_nothing(tmp_path):
    t, store, fake, z = _sent(tmp_path)
    t.dry_run = True
    before = len(fake.inputs)
    with patch("subprocess.run", side_effect=fake):
        assert t.reconcile(_ident()) == []
    assert len(fake.inputs) == before


def test_reconcile_lists_each_dir_once_in_one_session(tmp_path):
    t = _mag_transport()
    t.delivery_log = store = _store(tmp_path)
    for d in ("2026-08-10", "2026-08-11"):
        store.record_delivery(
            pipeline=t.name, dataset=f"OBS{d}T00:00", dest_id=t.name,
            files=[(f"magData/OBS{d}T00:00.zip", 4)],
            sent_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            verdict="arrived")
    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        got = t.reconcile(_ident())
    assert len(fake.inputs) == 1
    assert fake.inputs[0].splitlines().count('-ls -lna "magData"') == 1
    assert [v.verdict for _d, v in got] == ["missing", "missing"]


def test_ship_runs_two_sessions_and_no_reconcile(tmp_path):
    # Ruling R13: the daily reconcile is the daemon's tick, not ship()'s.
    t, store, fake, z = _sent(tmp_path)
    assert len(fake.inputs) == 2
    assert store.deliveries(t.name, "")[0].check_verdict == ""


def test_ship_never_calls_reconcile(tmp_path):
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    t.delivery_log = _store(tmp_path)
    t.reconcile = MagicMock(side_effect=RuntimeError("boom"))
    with patch("subprocess.run", side_effect=FakeSftp()):
        assert _send(t, rec).kind == "acked"
    t.reconcile.assert_not_called()


def _grape_sent(tmp_path, dates=("2026-06-27", "2026-06-28")):
    """Send GRAPE directory datasets with a store; return (t, store, fake)."""
    t = PswsMagnetometerSftp(instrument_id="367", table="grape.dataset")
    t.delivery_log = store = _store(tmp_path)
    fake = FakeSftp()
    for d in dates:
        sub = tmp_path / d
        sub.mkdir()
        _ds, rec = _grape_dataset(sub, date=d)
        with patch("subprocess.run", side_effect=fake):
            assert _send(t, rec).kind == "acked"
    return t, store, fake


def test_reconcile_with_one_dataset_dir_gone_reads_it_missing(tmp_path):
    t, store, fake = _grape_sent(tmp_path)
    fake.remove_tree("OBS2026-06-27T00-00")
    with patch("subprocess.run", side_effect=fake):
        got = t.reconcile(_ident())
    assert got is not None
    assert dict((d, v.verdict) for d, v in got) == {
        "OBS2026-06-27T00-00": "missing",
        "OBS2026-06-28T00-00": "arrived",
    }
    checks = {r.dataset: r.check_verdict for r in store.deliveries(t.name, "")}
    assert checks == {"OBS2026-06-27T00-00": "missing",
                      "OBS2026-06-28T00-00": "arrived"}
    # every reconcile listing is error-tolerant
    body = fake.inputs[-1].splitlines()
    assert all(l.startswith('-ls -lna "') for l in body[:-1])
    assert body[-1] == "quit"


def test_fake_strict_ls_of_a_missing_dir_aborts_the_batch(tmp_path):
    fake = FakeSftp()
    res = fake(["sftp"], input=b'ls -lna "gone"\nmkdir "after"\nquit\n')
    assert res.returncode == 1
    assert "Can't ls" in res.stdout.decode()
    assert "after" not in fake.dirs
    res = fake(["sftp"], input=b'-ls -lna "gone"\nmkdir "after"\nquit\n')
    assert res.returncode == 0
    assert "after" in fake.dirs


def test_session_one_lists_strictly(tmp_path):
    ds, rec = _grape_dataset(tmp_path)
    t = PswsMagnetometerSftp(instrument_id="367", table="grape.dataset")
    fake = FakeSftp()
    with patch("subprocess.run", side_effect=fake):
        assert _send(t, rec).kind == "acked"
    ls = [l for l in fake.inputs[0].splitlines() if "ls " in l]
    assert ls and all(l.startswith('ls -lna "') for l in ls)


def test_single_file_dataset_reports_no_extras(tmp_path):
    # A zip in a shared dir (magData/) shares it with every other day's zip;
    # none of them is "extra" to this dataset.
    z, rec = _zip_record(tmp_path, date="2026-08-11")
    t = _mag_transport()
    t.delivery_log = store = _store(tmp_path)
    fake = FakeSftp()
    fake.remote["magData/OBS2026-08-10T00:00.zip"] = 9
    fake.dirs.add("magData")
    with patch("subprocess.run", side_effect=fake):
        assert _send(t, rec).kind == "acked"
        got = t.reconcile(_ident())
    assert store.deliveries(t.name, "")[0].detail.endswith("extra 0")
    assert got[0][1].extra == ()


def test_directory_dataset_reports_extras_inside_its_tree(tmp_path):
    t, store, fake = _grape_sent(tmp_path, dates=("2026-06-28",))
    fake.remote["OBS2026-06-28T00-00/ch0/stray.bin"] = 5
    fake.remote["other.bin"] = 5  # outside the dataset's tree: not counted
    with patch("subprocess.run", side_effect=fake):
        got = t.reconcile(_ident())
    assert got[0][1].extra == ("OBS2026-06-28T00-00/ch0/stray.bin",)


def test_mkdirs_derive_from_the_plan_not_a_second_walk(tmp_path):
    ds, rec = _grape_dataset(tmp_path)
    (ds / "empty").mkdir()  # an empty subdirectory carries nothing to verify
    t = PswsMagnetometerSftp(instrument_id="367", table="grape.dataset")
    planned = t._planned_files(ds, ds.name)
    # A directory that appears after planning is in no line.
    (ds / "late").mkdir()
    (ds / "late" / "x.bin").write_bytes(b"x")
    lines = t._dir_put_lines(ds, ds.name, planned)
    assert not [l for l in lines if "late" in l or "empty" in l]
    mk = [l[len('-mkdir "'):-1] for l in lines if l.startswith("-mkdir")]
    puts = [l.rsplit('" "', 1)[1][:-1] for l in lines if l.startswith("put")]
    assert mk == sorted(mk)
    for d in mk:
        assert any(p == d or p.startswith(d + "/") for p in puts)
    assert all(posixpath.dirname(p) in mk for p in puts)


# ---- bounded sessions ----------------------------------------------------------


def test_reconcile_session_is_bounded_by_reconcile_timeout(tmp_path):
    t, store, fake, z = _sent(tmp_path)
    assert t.reconcile_timeout_sec == 300
    with patch("subprocess.run", side_effect=fake) as run_mock:
        t.reconcile(_ident())
    assert run_mock.call_args.kwargs["timeout"] == 300


def test_upload_session_keeps_xfer_timeout(tmp_path):
    z, rec = _zip_record(tmp_path)
    t = PswsMagnetometerSftp(instrument_id="RM3100", xfer_timeout_sec=1234,
                             reconcile_timeout_sec=7)
    with patch("subprocess.run", side_effect=FakeSftp()) as run_mock:
        _send(t, rec)
    assert {c.kwargs["timeout"] for c in run_mock.call_args_list} == {1234}


def test_sftp_argv_carries_server_alive_options(tmp_path):
    z, rec = _zip_record(tmp_path)
    t = PswsMagnetometerSftp(instrument_id="RM3100")
    with patch("subprocess.run", side_effect=FakeSftp()) as run_mock:
        _send(t, rec)
    for c in run_mock.call_args_list:
        argv = c.args[0]
        assert "ServerAliveInterval=15" in argv
        assert "ServerAliveCountMax=3" in argv


def test_reconcile_timeout_returns_none_and_records_nothing(tmp_path):
    import subprocess
    t, store, fake, z = _sent(tmp_path)
    with patch("subprocess.run",
               side_effect=subprocess.TimeoutExpired("sftp", 300)):
        assert t.reconcile(_ident()) is None
    assert "timed out" in t.last_reconcile_error
    row = store.deliveries(t.name, "")[0]
    assert not row.check_verdict
