"""Parse and judge wsprdaemon.org gateway receipts (pure functions).

A gateway writes one line per tar it saw:
``seen_utc\\tlogin\\ttar_name\\tsize\\tsha256\\tverdict`` into
``receipts/YYYY-MM-DD.tsv``.  A delivery is matched by its sha256, so a
same-name resend is judged on the content it last sent.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Callable, NamedTuple, Optional

from hs_uploader.watermark.base import Delivery

_FMT = "%Y-%m-%dT%H:%M:%SZ"
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
MISSING_GRACE = timedelta(hours=1)
# A send at or after 23:55:00Z may have its receipt in the next day's file.
LATE_SEND_SEC = 23 * 3600 + 55 * 60
# A check that read one of these is never repeated for the same send.
FINAL_VERDICTS = ("arrived", "corrupt")


class Receipt(NamedTuple):
    seen_utc: str
    login: str
    tar_name: str
    size: int
    sha256: str
    verdict: str


def parse_receipts(text: str) -> dict[str, Receipt]:
    """Map sha256 to Receipt; skip malformed lines; ``queued`` beats ``corrupt``."""
    out: dict[str, Receipt] = {}
    for raw in text.splitlines():
        f = raw.split("\t")
        if len(f) != 6 or not _HEX64.match(f[4]):
            continue
        try:
            size = int(f[3])
        except ValueError:
            continue
        r = Receipt(f[0], f[1], f[2], size, f[4], f[5])
        old = out.get(r.sha256)
        if old is None or (old.verdict != "queued" and r.verdict == "queued"):
            out[r.sha256] = r
    return out


def _send_day(sent_at: str) -> datetime:
    t = datetime.strptime(sent_at, _FMT).replace(tzinfo=timezone.utc)
    return t.replace(hour=0, minute=0, second=0, microsecond=0)


def receipt_days(sent_at: str) -> list[str]:
    d = _send_day(sent_at)
    return [d.strftime("%Y-%m-%d"), (d + timedelta(days=1)).strftime("%Y-%m-%d")]


def receipts_dir(remote_path: str) -> str:
    """Sibling of the upload directory: ``/uploads/`` -> ``/receipts``."""
    p = remote_path.rstrip("/")
    head, sep, _ = p.rpartition("/")
    return f"{head}{sep}receipts"


def judge(d: Delivery, receipts: dict[str, Receipt], days_present: set[str],
          now: datetime) -> tuple[str, str]:
    if not d.sha256:
        return "unknown", "no sha256 stored for this send"
    r = receipts.get(d.sha256)
    if r is not None:
        if r.verdict == "queued":
            return "arrived", f"gateway saw it {r.seen_utc}"
        if r.verdict == "corrupt":
            return "corrupt", f"gateway saw it {r.seen_utc}, corrupt"
    try:
        day, nxt = receipt_days(d.sent_at)
        sent = datetime.strptime(d.sent_at, _FMT)
    except ValueError:
        return "unknown", f"unreadable sent_at {d.sent_at}"
    late = sent.hour * 3600 + sent.minute * 60 + sent.second >= LATE_SEND_SEC
    if r is None and day in days_present and (nxt in days_present or not late):
        deadline = _send_day(d.sent_at) + timedelta(days=1) + MISSING_GRACE
        if now >= deadline:
            return "missing", f"no receipt on {day}/{nxt}"
    return "unknown", ""


def reconcile_receipts(
    log, pipeline: str,
    fetch: Callable[[str, list[str]], Optional[dict[str, str]]],
    *, days: int = 7, now: Optional[datetime] = None,
) -> Optional[list[tuple[str, str]]]:
    """Judge recent deliveries against gateway receipts and record the checks.

    ``fetch(dest_id, day_list)`` returns day -> file text for the files it
    read, or None when the session failed.  Returns None only when every
    server's fetch failed.  A send already checked ``arrived`` or
    ``corrupt`` is reported with that verdict but neither fetched nor
    recorded again; a ``missing`` one is checked again.  Each check names
    the sha256 it judged, so a same-name resend stays unchecked.
    """
    if log is None or not getattr(log, "supports_receipts", False):
        return []
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    rows = log.deliveries(pipeline, (now - timedelta(days=days)).strftime(_FMT))
    if not rows:
        return []
    by_dest: dict[str, list[Delivery]] = {}
    early: list[tuple[str, str]] = []
    for row in rows:
        # A final verdict stands until a resend clears it: report it, but
        # fetch nothing for it and record nothing again.
        if row.checked_at and row.check_verdict in FINAL_VERDICTS:
            early.append((row.dataset, row.check_verdict))
            continue
        try:
            receipt_days(row.sent_at)
        except ValueError:
            early.append((row.dataset, "unknown"))
            continue
        by_dest.setdefault(row.dest_id, []).append(row)
    if not by_dest:
        return early
    checked_at = now.strftime(_FMT)
    results: list[tuple[str, str]] = list(early)
    any_ok = False
    for dest, group in by_dest.items():
        wanted = sorted({x for d in group for x in receipt_days(d.sent_at)})
        texts = fetch(dest, wanted)
        if texts is None:
            continue
        any_ok = True
        present = set(texts)
        receipts: dict[str, Receipt] = {}
        for text in texts.values():
            for sha, r in parse_receipts(text).items():
                old = receipts.get(sha)
                if old is None or (old.verdict != "queued" and r.verdict == "queued"):
                    receipts[sha] = r
        for d in group:
            verdict, detail = judge(d, receipts, present, now)
            if verdict != "unknown":
                log.record_check(pipeline=pipeline, dataset=d.dataset,
                                 checked_at=checked_at, check_verdict=verdict,
                                 detail=detail, sha256=d.sha256)
            results.append((d.dataset, verdict))
    return results if any_ok else None
