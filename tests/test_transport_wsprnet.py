"""WsprNet transport — MEPT line rendering + HTTP multipart POST.

Stubs ``urlopen`` so the test suite stays offline.  Verifies the
wire-level shape (multipart fields + boundary) bytes-equals what
``wsprdaemon-client/bin/wd-upload-wsprnet`` emits for the same input,
plus the row-to-MEPT mapping for the columns that flow through
PskReporterTcp's psk.spots-or-wspr.spots renderers.
"""

from __future__ import annotations

from datetime import datetime, timezone
from io import BytesIO
from typing import Any
from unittest.mock import MagicMock

import pytest

from hs_uploader import StationIdentity
from hs_uploader.core import Outcome, Record, RecordBatch
from hs_uploader.transports import WsprNet
from hs_uploader.transports.wsprnet import (
    MAX_SPOTS_PER_UPLOAD,
    _build_multipart,
    _record_to_mept,
)


def _ident(call="AC0G/B1", grid="EM38ww"):
    return StationIdentity(call=call, grid=grid)


def _spot(
    *,
    when=datetime(2026, 5, 7, 0, 42, tzinfo=timezone.utc),
    tx_sign="KC1KOP",
    tx_loc="FN41",
    freq_mhz=18.106073,
    sync=1,
    snr=-22,
    dt=0.2,
    power=23,
    drift=0,
    code=2,    # 2 = WSPR-2 (W-mode); was 1 before but no real WSPR mode is 1
):
    return Record(
        table="wspr.spots",
        time=when,
        columns={
            "tx_sign":       tx_sign,
            "tx_loc":        tx_loc,
            "frequency_mhz": freq_mhz,
            "sync_quality":  sync,
            "snr":           snr,
            "dt":            dt,
            "power":         power,
            "drift":         drift,
            "code":          code,
        },
    )


# ---- row → MEPT ----


def test_record_to_mept_renders_canonical_line():
    """Byte-identical W-mode format vs v1 wd-decode line 345:
       "%-6s %4s %5.2f %3d %5.2f %12.7f %-14s %-6s %2d %2d %4d"
    """
    line = _record_to_mept(_spot())
    assert line == (
        "260507 0042  1.00 -22  0.20   18.1060730 KC1KOP         FN41   23  0    2"
    )


def test_record_to_mept_drops_grid_when_absent():
    """Compound calls (e.g. ``W1/AJ8S``) frequently have no grid;
    v1 still emits the grid field as left-padded empty (6 chars wide)
    matching wd-decode's `%-6s` format — wsprnet.org tolerates an
    empty grid column.  Drop-in compatibility means we emit the
    same wire bytes, not a different shape."""
    line = _record_to_mept(_spot(tx_sign="W1/AJ8S", tx_loc="", snr=-16,
                                 dt=0.8, freq_mhz=18.106155, code=2))
    assert line == (
        "260507 0042  1.00 -16  0.80   18.1061550 W1/AJ8S               23  0    2"
    )


def test_record_to_mept_skips_unresolved_hash():
    """wsprd emits ``<...>`` when a 22-bit hash can't be mapped to a
    real callsign — these are noise, not spots, and must not ship."""
    assert _record_to_mept(_spot(tx_sign="<...>")) is None


def test_record_to_mept_skips_missing_call():
    assert _record_to_mept(_spot(tx_sign="")) is None


def _v2_spot(
    *,
    when=datetime(2026, 5, 7, 0, 42, tzinfo=timezone.utc),
    callsign="KC1KOP",
    grid="FN41",
    freq_hz=18_106_073,
    sync_quality=1.0,
    snr_db=-22,
    dt=0.2,
    pwr_dbm=23,
    drift_hz_per_s=0.0,
    pkt_mode=2,
    mode="W2",
):
    """v2 sink.db row shape (wspr-recorder's `spot_to_row` output)."""
    return Record(
        table="wspr.spots",
        time=when,
        columns={
            "callsign":       callsign,
            "grid":           grid,
            "frequency_hz":   freq_hz,
            "sync_quality":   sync_quality,
            "snr_db":         snr_db,
            "dt":             dt,
            "pwr_dbm":        pwr_dbm,
            "drift_hz_per_s": drift_hz_per_s,
            "pkt_mode":       pkt_mode,
            "mode":           mode,
        },
    )


def test_v2_schema_row_renders_same_wire_bytes():
    """Regression: v2 sink.db row (callsign / frequency_hz / snr_db /
    pwr_dbm / drift_hz_per_s / pkt_mode / mode) must produce identical
    wire bytes to the equivalent legacy row.  Before this fix, v2
    rows produced empty bodies (silent acked) because the transport
    only knew the legacy field names — wsprnet.org received nothing
    after the Pipeline-v2 cutover."""
    legacy = _spot()
    v2 = _v2_spot()
    assert _record_to_mept(legacy) == _record_to_mept(v2)


def test_v2_drift_hz_per_s_converted_to_hz_per_min():
    """Producer stores drift as Hz/s float; wire format wants Hz/min
    integer.  Multiply by 60 and round."""
    r = _v2_spot(drift_hz_per_s=0.1)   # 0.1 Hz/s = 6 Hz/min
    line = _record_to_mept(r)
    # The drift field is the 10th whitespace-token in W-mode output.
    parts = line.split()
    assert parts[9] == "6"


def test_v2_fmode_uses_jt9_format():
    """F-mode (FST4W) rows use a different format: %5.1f for sync
    (one decimal) and %3.0f for snr (zero decimals), drift hardcoded
    to 0.  Matches v1 wd-decode line 466."""
    r = _v2_spot(mode="F2", pkt_mode=3,
                 sync_quality=77.0, snr_db=-1, freq_hz=10_140_101)
    line = _record_to_mept(r)
    # F-mode wire format from v1:
    #   "260514 1158  77.0  -1  0.20   10.1401010 KC1KOP         FN41   23  0    3"
    assert line == (
        "260507 0042  77.0  -1  0.20   10.1401010 KC1KOP         FN41   23  0    3"
    )


@pytest.mark.parametrize("mode,pkt_mode,wsprnet_code", [
    ("W2", 2, 2),     # WSPR-2
    ("F2", 3, 3),     # FST4W-120
    ("F5", 6, 5),     # FST4W-300
    ("F15", 16, 15),  # FST4W-900
    ("F30", 31, 30),  # FST4W-1800
    ("W15", 15, 15),  # WSPR-15
])
def test_mode_code_is_wsprnets_not_wsprdaemons(mode, pkt_mode, wsprnet_code):
    """wspr-recorder stores wsprdaemon's pkt_mode (W2 2, F2 3, F5 6, F15 16,
    F30 31); wsprnet.org's mode column wants 2/3/5/15/30.  Sent raw, the
    FST4W-300/900/1800 spots showed as mode "unknown" (wspr.live code -1:
    B1A 25 and ND 12 in 6 h, 2026-11-07).  Same table as wspr-recorder's
    decode_mode.WSPRNET_MODE_MAP, which only its legacy upload path used."""
    line = _record_to_mept(_v2_spot(mode=mode, pkt_mode=pkt_mode))
    assert line.split()[-1] == str(wsprnet_code)


def test_wspr15_posts_in_the_wspr_format():
    """WSPR-15 comes from wsprd, as WSPR-2 does, so its line keeps wsprd's
    two-decimal sync and its drift, which the FST4W format drops."""
    r = _v2_spot(mode="W15", pkt_mode=15, drift_hz_per_s=0.1)
    assert _record_to_mept(r) == _record_to_mept(
        _v2_spot(drift_hz_per_s=0.1))[:-2] + "15"


def test_legacy_code_column_is_translated_too():
    """A file-source row carries the same wsprdaemon codes under ``code``."""
    line = _record_to_mept(_spot(code=6))
    assert line.split()[-1] == "5"


def test_old_pkt_name_still_posts_wsprnets_code():
    line = _record_to_mept(_v2_spot(mode="PKT16", pkt_mode=16))
    assert line.split()[-1] == "15"


def test_unknown_codes_pass_through_unchanged():
    """A code outside the table (already a wsprnet code, or something new)
    is sent as it is, never guessed."""
    line = _record_to_mept(_v2_spot(mode="F5", pkt_mode=5))
    assert line.split()[-1] == "5"


def test_v2_bracketed_resolved_callsign_passes_through():
    """Type-3 hash-resolved calls like ``<AK4MI>`` are valid spots
    (v1 wd-upload-wsprnet._has_hash_callsign drops only ``<...>``).
    The brackets ride on the wire; wsprnet.org's server strips them."""
    r = _v2_spot(callsign="<AK4MI>")
    line = _record_to_mept(r)
    assert "<AK4MI>" in line


def test_record_to_mept_falls_back_to_frequency_hz():
    """Some sources emit ``frequency`` (Hz) but not ``frequency_mhz``.
    The renderer should compute MHz when only Hz is present."""
    r = Record(
        table="wspr.spots",
        time=datetime(2026, 5, 7, 0, 42, tzinfo=timezone.utc),
        columns={
            "tx_sign":   "K1ABC",
            "tx_loc":    "FN42",
            "frequency": 14_097_000,  # Hz
            "snr":       -10,
            "dt":        0.1,
            "power":     23,
        },
    )
    line = _record_to_mept(r)
    assert "14.097000" in line


# ---- batch / sort ----


def test_ship_sorts_by_date_time_freq():
    """Canonical wsprnet sort order: (date, time, freq).  Out-of-order
    input must be reordered before the body goes on the wire — the
    central server uses the line order to break ties."""
    early = _spot(freq_mhz=14.097100, tx_sign="K1ABC", tx_loc="FN42")
    later_lower_freq = _spot(
        when=datetime(2026, 5, 7, 0, 44, tzinfo=timezone.utc),
        freq_mhz=7.040000, tx_sign="K2DEF", tx_loc="FN30",
    )
    later_higher_freq = _spot(
        when=datetime(2026, 5, 7, 0, 44, tzinfo=timezone.utc),
        freq_mhz=14.097200, tx_sign="K3GHI", tx_loc="EM34",
    )
    body = WsprNet()._build_mept_body([
        later_higher_freq, early, later_lower_freq,
    ])  # noqa: SLF001
    text = body.decode()
    lines = [l for l in text.splitlines() if l]
    assert len(lines) == 3
    assert lines[0].split()[6] == "K1ABC"   # earliest time
    assert lines[1].split()[6] == "K2DEF"   # later time, lower freq
    assert lines[2].split()[6] == "K3GHI"


def test_batch_policy_caps_at_999():
    """wsprnet's hard server-side limit per transaction.  Larger
    batches are silently truncated by the gateway — the BatchPolicy
    keeps the orchestrator from emitting them in the first place."""
    assert MAX_SPOTS_PER_UPLOAD == 999
    assert WsprNet(max_spots_per_upload=5000).batch_policy().max_records == 999


def test_by_default_250_spots_go_per_post():
    """⛔ Under load wsprnet took 255 s for 123 spots (K9TRV-5, 2026-11-13):
    999 per post could never finish inside the timeout.  250 can."""
    t = WsprNet()
    assert t.batch_policy().max_records == 250
    assert 250 * (255 / 123) <= t.upload_timeout_sec


# ---- multipart wire shape ----


def test_multipart_body_matches_wd_upload_wsprnet_shape():
    """Bytes-equal to what wd-upload-wsprnet emits for the same input
    — diff-friendly for the wsprdaemon-client migration."""
    body = _build_multipart(
        version="WD_4.0",
        call="AC0G/B1",
        grid="EM38ww",
        allmept=b"260507 0042 1 -22 0.2 18.106073 KC1KOP FN41 23 0 1\n",
    )
    # The on-wire boundary is two literal hyphens then the constant
    # ``--------WD4MeptBoundary`` (matching wd-upload-wsprnet's ``b'--'
    # + boundary`` prefix).
    B = b"----------WD4MeptBoundary"
    expected = (
        B + b"\r\n"
        + b'Content-Disposition: form-data; name="version"\r\n\r\n'
        + b"WD_4.0\r\n"
        + B + b"\r\n"
        + b'Content-Disposition: form-data; name="call"\r\n\r\n'
        + b"AC0G/B1\r\n"
        + B + b"\r\n"
        + b'Content-Disposition: form-data; name="grid"\r\n\r\n'
        + b"EM38ww\r\n"
        + B + b"\r\n"
        + b'Content-Disposition: form-data; name="allmept"; '
        + b'filename="spots.txt"\r\n'
        + b"Content-Type: text/plain\r\n\r\n"
        + b"260507 0042 1 -22 0.2 18.106073 KC1KOP FN41 23 0 1\n\r\n"
        + B + b"--\r\n"
    )
    assert body == expected


# ---- ship / replay / outcomes ----


class _FakeResp:
    # wsprnet's real wording; a reply without "N out of M spot" is retried.
    def __init__(self, status=200, body=b"1 out of 1 spot(s) added<br>"):
        self.status = status
        self._body = body

    def read(self) -> bytes:
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_ship_returns_acked_on_2xx():
    captured: dict = {}

    def fake_urlopen(req, timeout):
        captured["url"] = req.full_url
        captured["body"] = req.data
        captured["headers"] = dict(req.header_items())
        return _FakeResp(status=200)

    t = WsprNet(urlopen=fake_urlopen, version="hs-uploader/0.1")
    batch = RecordBatch(records=(_spot(),), cursor_after=b"")
    outcome = t.ship(batch, _ident())
    assert outcome.kind == "acked"
    assert captured["url"] == "http://wsprnet.org/meptspots.php"
    # version field is prefixed "WD_" to match wd-upload-wsprnet.
    assert b'name="version"\r\n\r\nWD_hs-uploader/0.1' in captured["body"]
    assert b'name="call"\r\n\r\nAC0G/B1' in captured["body"]
    assert b'name="grid"\r\n\r\nEM38ww' in captured["body"]
    # Content-Type carries the boundary inline.
    ct = next(
        v for k, v in captured["headers"].items()
        if k.lower() == "content-type"
    )
    assert "multipart/form-data; boundary=" in ct


def test_ship_retries_a_5xx():
    """Policy since 2026-11-13 (Rob, replacing 2026-05-14's "never retry"):
    a 5xx says nothing about whether wsprnet recorded the spots, so it is
    retried — after the pipeline's 120 s floor, see the RetryPolicy tests."""
    import urllib.error

    def fake_urlopen(req, timeout):
        raise urllib.error.HTTPError(
            req.full_url, 502, "Bad Gateway",
            hdrs={}, fp=BytesIO(b"gateway error"),
        )

    t = WsprNet(urlopen=fake_urlopen)
    batch = RecordBatch(records=(_spot(),), cursor_after=b"")
    outcome = t.ship(batch, _ident())
    assert outcome.kind == "retry_later"
    assert "502" in outcome.reason


def test_ship_acks_a_4xx_without_retrying():
    """wsprnet read the request and refused it; the same bytes would be
    refused again."""
    import urllib.error

    def fake_urlopen(req, timeout):
        raise urllib.error.HTTPError(
            req.full_url, 400, "Bad Request", hdrs={}, fp=BytesIO(b"no"),
        )

    t = WsprNet(urlopen=fake_urlopen)
    outcome = t.ship(RecordBatch(records=(_spot(),), cursor_after=b""),
                     _ident())
    assert outcome.kind == "acked"
    assert "400" in outcome.reason


def test_ship_retries_a_timeout_or_network_error():
    """⛔ Policy since 2026-11-13 (Rob): acking a timeout LOST the batch
    whenever wsprnet had not recorded it — the eight Sigmond stations that
    posted directly were 7-15 % short on wsprnet, while the WD30 forwarder,
    which retries, was 0.2-0.8 % short.  The 2026-05-23 worry, a retry
    landing on top of a first copy wsprnet is still recording, is handled
    by the 120 s retry floor, not by giving up."""
    import urllib.error

    def fake_urlopen(req, timeout):
        raise urllib.error.URLError("connection refused")

    t = WsprNet(urlopen=fake_urlopen)
    batch = RecordBatch(records=(_spot(),), cursor_after=b"")
    outcome = t.ship(batch, _ident())
    assert outcome.kind == "retry_later"
    assert "connection refused" in outcome.reason


def test_a_2xx_with_no_spot_count_is_retried():
    """K9TRV-5, 2026-11-13: wsprnet answered some uploads with a 20-byte
    empty HTML page.  That says nothing about the spots."""
    t = WsprNet(urlopen=lambda req, timeout: _FakeResp(
        body=b"<html>\n\n<body>\n"))
    outcome = t.ship(RecordBatch(records=(_spot(),), cursor_after=b""),
                     _ident())
    assert outcome.kind == "retry_later"


def _limit_server(limit_after):
    """A fake wsprnet that refuses known spots and stops after
    `limit_after` duplicates, the way meptspots.php does."""
    seen = set()
    posts = []

    def urlopen(req, timeout):
        body = req.data.split(b'filename="spots.txt"')[1]
        body = body.split(b"\r\n\r\n", 1)[1].rsplit(b"\r\n--", 1)[0]
        lines = [ln for ln in body.split(b"\n") if ln.strip()]
        posts.append(len(lines))
        added = read = dupes = 0
        for ln in lines:
            read += 1
            if ln in seen:
                dupes += 1
            else:
                seen.add(ln)
                added += 1
            if dupes >= limit_after:
                return _FakeResp(body=(
                    b"Upload limit of 1000 spots or 100 dupes reached.<br>"
                    + f"{added} out of {read} spot(s) added<br>".encode()))
        return _FakeResp(body=f"{added} out of {read} spot(s) added".encode())

    return urlopen, seen, posts


def test_the_lines_wsprnet_never_READ_after_its_dupe_cutoff_are_posted_again():
    """⛔ "Upload limit ... 100 dupes reached. 0 out of 100 spot(s) added":
    wsprnet stopped reading.  Acking that batch lost every line after the
    first 100.  They were never processed, so they are re-posted at once."""
    urlopen, seen, posts = _limit_server(limit_after=3)
    spots = tuple(_spot(tx_sign=f"K{i:03d}A", freq_mhz=14.0971 + i * 0.001)
                  for i in range(10))
    t = WsprNet(urlopen=urlopen)
    # wsprnet already holds the first 5 (an earlier, timed-out copy).
    first = t.serialize_for_retry(RecordBatch(records=spots[:5],
                                              cursor_after=b""), _ident())
    seen.update(ln for ln in first.split(b"\n") if ln.strip())
    outcome = t.ship(RecordBatch(records=spots, cursor_after=b""), _ident())
    assert outcome.kind == "acked"
    assert len(seen) == 10, "every spot must reach wsprnet"
    assert posts == [10, 7], posts
    assert outcome.reason == "5/10 added"


def test_ship_permanent_failure_when_call_missing():
    """wsprnet rejects unauthenticated uploads — surfacing as
    permanent_failure (not retry_later) lets the deliverable
    dead-letter immediately instead of beating up the gateway."""
    t = WsprNet(urlopen=lambda *a, **k: _FakeResp())
    batch = RecordBatch(records=(_spot(),), cursor_after=b"")
    outcome = t.ship(batch, StationIdentity(call="", grid="EM38ww"))
    assert outcome.kind == "permanent"


def test_ship_acks_empty_batch_without_calling_server():
    """If every record was filtered (all unresolved hashes / missing
    call), there's nothing to POST.  Acking-without-shipping advances
    the watermark past the rows without burning a network round-trip."""
    calls = {"n": 0}

    def fake_urlopen(*args, **kwargs):
        calls["n"] += 1
        return _FakeResp()

    t = WsprNet(urlopen=fake_urlopen)
    batch = RecordBatch(
        records=(_spot(tx_sign="<...>"),),  # filtered
        cursor_after=b"",
    )
    outcome = t.ship(batch, _ident())
    assert outcome.kind == "acked"
    assert calls["n"] == 0


def test_serialize_for_retry_is_byte_stable():
    """The retry payload must be the exact body the first attempt
    sent — replay through the deliverables queue should never
    re-render against potentially-changed row data."""
    batch = RecordBatch(records=(_spot(),), cursor_after=b"")
    t = WsprNet()
    blob = t.serialize_for_retry(batch, _ident())
    assert blob == t._build_mept_body(batch.records)  # noqa: SLF001
    # v1 wd-decode line-345 wire format — byte-identical match.
    assert blob.startswith(
        b"260507 0042  1.00 -22  0.20   18.1060730 KC1KOP         FN41"
    )


def test_replay_posts_the_stored_blob_verbatim():
    captured: dict = {}

    def fake_urlopen(req, timeout):
        captured["body"] = req.data
        return _FakeResp(status=200)

    t = WsprNet(urlopen=fake_urlopen)
    blob = b"260507 0042 1 -22 0.2 18.106073 KC1KOP FN41 23 0 1\n"
    outcome = t.replay(blob, _ident())
    assert outcome.kind == "acked"
    # The allmept body section is the blob, byte-for-byte.
    assert blob + b"\r\n--" in captured["body"]


# ---- ACCEPTS / primary_table ----


def test_accepts_wspr_spots_versions():
    """Updated 2026-05-23: producers write schema_version=2 (and
    we declare room for 3) — ACCEPTS lists the actually-supported
    versions rather than a single legacy value."""
    assert WsprNet().ACCEPTS == {"wspr.spots": [1, 2, 3]}


def test_primary_table_is_wspr_spots():
    assert WsprNet().primary_table() == "wspr.spots"


# ---- multi-source dedup (multi-RX888 plan, phase 5) ----


def test_dedup_collapses_duplicate_spots_keeping_max_snr():
    from hs_uploader.transports.wsprnet import dedup_records_for_wsprnet
    when = datetime(2026, 5, 19, 21, 22, tzinfo=timezone.utc)
    weak = _spot(when=when, tx_sign="K9XX", tx_loc="EN52",
                 freq_mhz=14.097100, snr=-22)
    strong = _spot(when=when, tx_sign="K9XX", tx_loc="EN52",
                   freq_mhz=14.097100, snr=-5)
    different_call = _spot(when=when, tx_sign="W1AW", tx_loc="FN31",
                           freq_mhz=14.097200, snr=-15)
    out = dedup_records_for_wsprnet([weak, strong, different_call])
    # K9XX collapses to one record — the -5 dB one (max SNR).  W1AW
    # passes through untouched as a different spot.
    snrs = sorted(r.columns["snr"] for r in out)
    calls = sorted(r.columns["tx_sign"] for r in out)
    assert calls == ["K9XX", "W1AW"]
    assert -5 in snrs and -15 in snrs
    assert -22 not in snrs


def test_dedup_quantizes_frequency_to_100hz():
    """Two receivers report the same spot at frequencies differing by
    < 100 Hz — should collapse to one.  Differing by > 100 Hz is treated
    as two distinct spots."""
    from hs_uploader.transports.wsprnet import dedup_records_for_wsprnet
    when = datetime(2026, 5, 19, 21, 22, tzinfo=timezone.utc)
    # 14.0971000 vs 14.0971002 — within the 0.0001 MHz quantum
    a = _spot(when=when, tx_sign="K9XX", freq_mhz=14.0971000, snr=-10)
    b = _spot(when=when, tx_sign="K9XX", freq_mhz=14.0971002, snr=-8)
    # 14.0971000 vs 14.0975000 — 400 Hz apart, distinct spots
    c = _spot(when=when, tx_sign="K9XX", freq_mhz=14.0975000, snr=-12)
    out = dedup_records_for_wsprnet([a, b, c])
    snrs = sorted(r.columns["snr"] for r in out)
    # a+b collapse (kept -8), c distinct
    assert -8 in snrs and -12 in snrs
    assert -10 not in snrs
    assert len(out) == 2


def test_dedup_uses_snr_db_when_snr_absent():
    """v2 sink.db rows carry ``snr_db`` not ``snr``.  Dedup must read
    either name to pick the max-SNR winner."""
    from hs_uploader.transports.wsprnet import dedup_records_for_wsprnet
    from hs_uploader.core import Record
    when = datetime(2026, 5, 19, 21, 22, tzinfo=timezone.utc)
    weak = Record(table="wspr.spots", time=when, columns={
        "callsign": "K9XX", "frequency_hz": 14097100, "snr_db": -22,
        "pwr_dbm": 23, "drift_hz_per_s": 0.0, "pkt_mode": 2,
    })
    strong = Record(table="wspr.spots", time=when, columns={
        "callsign": "K9XX", "frequency_hz": 14097100, "snr_db": -5,
        "pwr_dbm": 23, "drift_hz_per_s": 0.0, "pkt_mode": 2,
    })
    out = dedup_records_for_wsprnet([weak, strong])
    assert len(out) == 1
    assert out[0].columns["snr_db"] == -5


def test_dedup_preserves_input_order_for_ties():
    """When two records have identical SNR, keep the first (matches
    wsprnet_audit's INSERT OR IGNORE first-write-wins semantics)."""
    from hs_uploader.transports.wsprnet import dedup_records_for_wsprnet
    when = datetime(2026, 5, 19, 21, 22, tzinfo=timezone.utc)
    first = _spot(when=when, tx_sign="K9XX", freq_mhz=14.097100, snr=-10,
                  tx_loc="EN52")
    second = _spot(when=when, tx_sign="K9XX", freq_mhz=14.097100, snr=-10,
                   tx_loc="FN31")   # different grid — only kept if "first"
    out = dedup_records_for_wsprnet([first, second])
    assert len(out) == 1
    assert out[0].columns["tx_loc"] == "EN52"


def test_dedup_passes_through_malformed_records_unchanged():
    """Records that fail the dedup-shape check (missing time, missing
    call, etc.) must still appear in the output so ``_record_to_mept``
    can drop them at format time with its own filter logic.  This
    keeps dedup orthogonal to the existing filter rules."""
    from hs_uploader.transports.wsprnet import dedup_records_for_wsprnet
    from hs_uploader.core import Record
    when = datetime(2026, 5, 19, 21, 22, tzinfo=timezone.utc)
    good = _spot(when=when, tx_sign="K9XX", snr=-10)
    no_call = Record(table="wspr.spots", time=when, columns={
        "frequency_mhz": 14.097, "snr": -8,
    })
    no_time = Record(table="wspr.spots", time=None, columns={
        "tx_sign": "K9XX", "frequency_mhz": 14.097, "snr": -8,
    })
    out = dedup_records_for_wsprnet([good, no_call, no_time])
    # All three pass through (good as the deduped winner, the others
    # because they didn't match the dedup shape).
    assert len(out) == 3


def test_ship_collapses_duplicates_in_posted_body():
    """End-to-end through ``ship()``: a batch containing two copies of
    the same spot only emits ONE MEPT line in the posted body."""
    captured: dict = {}

    def fake_urlopen(req, timeout):
        captured["body"] = req.data
        return _FakeResp(status=200)

    when = datetime(2026, 5, 19, 21, 22, tzinfo=timezone.utc)
    weak = _spot(when=when, tx_sign="K9XX", freq_mhz=14.097100, snr=-22)
    strong = _spot(when=when, tx_sign="K9XX", freq_mhz=14.097100, snr=-5)
    batch = RecordBatch(records=(weak, strong), cursor_after=b"")
    WsprNet(urlopen=fake_urlopen).ship(batch, _ident())

    # Count MEPT lines in the body (each line starts with the 6-digit
    # YYMMDD prefix).
    n_lines = captured["body"].count(b"260519 2122 ")
    assert n_lines == 1
    # And the winning SNR is -5 (the strong record).
    assert b" -5 " in captured["body"]
    assert b" -22 " not in captured["body"]


# ----- async upload API (W1GJM) -----

class _JsonResp:
    def __init__(self, payload, status=200):
        import json as _json
        self.status = status
        self._body = _json.dumps(payload).encode()

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_async_submit_and_poll_done():
    """Submit returns a nonce; status poll returns done with counts."""
    calls = []

    def fake_urlopen(req, timeout):
        calls.append((req.method, req.full_url))
        if req.full_url.endswith("/upload"):
            return _JsonResp({"nonce": "abc123", "queued": True})
        # status poll
        return _JsonResp({
            "nonce": "abc123", "status": "done",
            "accepted": 48, "submitted": 50, "processing_ms": 1820,
        })

    t = WsprNet(
        urlopen=fake_urlopen,
        api_base_url="https://wsprnet.org/api/upload/v1",
        poll_interval_sec=0.01,
    )
    outcome = t.ship(RecordBatch(records=(_spot(),), cursor_after=b""), _ident())
    assert outcome.kind == "acked"
    assert outcome.reason == "48/50 added"
    # Submit went to <base>/upload, then a status GET to <base>/status/<nonce>.
    assert calls[0] == ("POST", "https://wsprnet.org/api/upload/v1/upload")
    assert ("GET", "https://wsprnet.org/api/upload/v1/status/abc123") in calls


def test_async_status_failed_is_retried():
    """Since 2026-11-13 (Rob): a failed job says nothing about whether
    wsprnet kept the spots, so it is retried after the 120 s floor."""
    def fake_urlopen(req, timeout):
        if req.full_url.endswith("/upload"):
            return _JsonResp({"nonce": "n1", "queued": True})
        return _JsonResp({"nonce": "n1", "status": "failed",
                          "accepted": 0, "submitted": 5})

    t = WsprNet(urlopen=fake_urlopen,
                api_base_url="https://wsprnet.org/api/upload/v1",
                poll_interval_sec=0.01)
    outcome = t.ship(RecordBatch(records=(_spot(),), cursor_after=b""), _ident())
    assert outcome.kind == "retry_later"
    assert "0/5 added" in outcome.reason


def test_async_no_nonce_is_retried():
    def fake_urlopen(req, timeout):
        return _JsonResp({"queued": False, "error": "bad"})

    t = WsprNet(urlopen=fake_urlopen,
                api_base_url="https://wsprnet.org/api/upload/v1",
                poll_interval_sec=0.01)
    outcome = t.ship(RecordBatch(records=(_spot(),), cursor_after=b""), _ident())
    assert outcome.kind == "retry_later"
    assert "no nonce" in outcome.reason


@pytest.mark.parametrize("exc_factory, expect", [
    (lambda url: __import__("urllib.error").error.HTTPError(
        url, 500, "Internal Server Error", hdrs={}, fp=BytesIO(b"oops")),
     "retry_later"),
    (lambda url: __import__("urllib.error").error.URLError(
        "[Errno 110] Connection timed out"), "retry_later"),
    (lambda url: __import__("urllib.error").error.HTTPError(
        url, 400, "Bad Request", hdrs={}, fp=BytesIO(b"no")), "acked"),
])
def test_a_failed_async_SUBMIT_is_retried_unless_refused(exc_factory, expect):
    """⛔ 2026-11-12/13: every async submit that failed (HTTP 500, timeout)
    was acked, and each was a whole WSPR cycle missing from wsprnet —
    AB4EJ lost 119 cycles in 24 h to 28 HTTP 500s and 52 submit timeouts.
    A 4xx was read and refused, so it is still acked."""
    def fake_urlopen(req, timeout):
        raise exc_factory(req.full_url)

    t = WsprNet(urlopen=fake_urlopen,
                api_base_url="https://wsprnet.org/api/upload/v1",
                poll_interval_sec=0.01)
    outcome = t.ship(RecordBatch(records=(_spot(),), cursor_after=b""), _ident())
    assert outcome.kind == expect


def test_async_poll_timeout_is_acked():
    """Status never reaches done within poll_max_sec → acked, not retried."""
    def fake_urlopen(req, timeout):
        if req.full_url.endswith("/upload"):
            return _JsonResp({"nonce": "n2", "queued": True})
        return _JsonResp({"nonce": "n2", "status": "processing"})

    t = WsprNet(urlopen=fake_urlopen,
                api_base_url="https://wsprnet.org/api/upload/v1",
                poll_interval_sec=0.01, poll_max_sec=0.05)
    outcome = t.ship(RecordBatch(records=(_spot(),), cursor_after=b""), _ident())
    assert outcome.kind == "acked"
    assert "pending" in outcome.reason or "processing" in outcome.reason


def test_async_disabled_uses_legacy_url():
    captured = {}

    def fake_urlopen(req, timeout):
        captured["url"] = req.full_url
        return _FakeResp(status=200)

    t = WsprNet(urlopen=fake_urlopen)  # no api_base_url
    t.ship(RecordBatch(records=(_spot(),), cursor_after=b""), _ident())
    assert captured["url"] == "http://wsprnet.org/meptspots.php"


def test_async_surfaces_rejections_in_reason():
    def fake_urlopen(req, timeout):
        if req.full_url.endswith("/upload"):
            return _JsonResp({"nonce": "n3", "queued": True})
        return _JsonResp({
            "nonce": "n3", "status": "done", "accepted": 48,
            "submitted": 50, "rejected": 2,
            "rejections": [{"call": "W4UK/P", "reason": "no_grid"},
                           {"call": "AB1CD", "reason": "no_grid"}],
        })
    t = WsprNet(urlopen=fake_urlopen,
                api_base_url="https://wsprnet.org/api/upload/v1",
                poll_interval_sec=0.01)
    oc = t.ship(RecordBatch(records=(_spot(),), cursor_after=b""), _ident())
    assert oc.kind == "acked"
    assert oc.reason == "48/50 added, 2 rejected"


def test_full_resolution_frequency_does_not_change_wsprnet_bytes():
    """wspr-recorder's ``frequency_mhz_full`` (sub-Hz, for wsprdaemon.org)
    is not wsprnet's: its line stays the integer-Hz frequency_hz's."""
    plain = _v2_spot(freq_hz=18_106_073)
    fine = _v2_spot(freq_hz=18_106_073)
    fine.columns["frequency_mhz_full"] = 18.106073456
    assert _record_to_mept(fine) == _record_to_mept(plain)
