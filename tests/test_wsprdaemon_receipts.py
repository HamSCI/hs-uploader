"""Receipt parsing and judging (pure functions)."""
from datetime import datetime, timezone

from hs_uploader.transports.wsprdaemon_receipts import (
    Receipt, judge, parse_receipts, receipt_days, receipts_dir,
    reconcile_receipts,
)
from hs_uploader.watermark.base import Delivery

NOW = datetime(2026, 12, 20, 2, 0, 0, tzinfo=timezone.utc)
SHA = "a" * 64
SHB = "b" * 64


def line(sha=SHA, verdict="queued", login="noisegraphs", size="10",
         seen="2026-12-18T12:00:05Z", name="x.tar"):
    return "\t".join([seen, login, name, size, sha, verdict]) + "\n"


def dlv(sha=SHA, sent="2026-12-18T12:00:00Z", dest="gw1", ds="d1"):
    return Delivery("p", ds, dest, [], sent, "ok", "", "", "", sha)


def test_parse_skips_malformed_and_foreign_lines():
    text = (line() + line(sha="z" * 64) + line(size="ten")
            + line(sha=SHB, login="other")
            + line(sha="c" * 64) .rstrip("\n") + "\textra\n" + "junk\n")
    got = parse_receipts(text)
    assert set(got) == {SHA, SHB}
    assert got[SHB].login == "other"
    assert got[SHA].size == 10


def test_queued_beats_corrupt_for_same_sha():
    for text in (line(verdict="corrupt") + line(),
                 line() + line(verdict="corrupt")):
        assert parse_receipts(text)[SHA].verdict == "queued"


def test_receipt_days_spans_next_day():
    assert receipt_days("2026-12-18T23:59:58Z") == ["2026-12-18", "2026-12-19"]


def test_late_send_matches_next_day_file():
    r = parse_receipts(line(seen="2026-12-19T00:00:03Z"))
    v, detail = judge(dlv(sent="2026-12-18T23:59:58Z"), r,
                      {"2026-12-19"}, NOW)
    assert v == "arrived" and "2026-12-19T00:00:03Z" in detail


def test_corrupt_verdict():
    r = parse_receipts(line(verdict="corrupt"))
    assert judge(dlv(), r, {"2026-12-18"}, NOW)[0] == "corrupt"


def test_same_name_resend_judged_on_latest_sha():
    r = parse_receipts(line(sha=SHA))
    v, _ = judge(dlv(sha=SHB), r, {"2026-12-18"}, NOW)
    assert v == "missing"


def test_no_file_means_unknown_never_missing():
    assert judge(dlv(), {}, set(), NOW)[0] == "unknown"


def test_missing_waits_for_day_end_plus_1h():
    d = dlv()
    t1 = datetime(2026, 12, 19, 0, 30, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 19, 1, 0, tzinfo=timezone.utc)
    assert judge(d, {}, {"2026-12-18"}, t1)[0] == "unknown"
    v, detail = judge(d, {}, {"2026-12-18"}, t2)
    assert v == "missing" and detail == "no receipt on 2026-12-18/2026-12-19"


def test_empty_sha_is_unknown():
    assert judge(dlv(sha=""), parse_receipts(line()), {"2026-12-18"},
                 NOW)[0] == "unknown"


def test_receipts_dir_sibling():
    assert receipts_dir("uploads") == "receipts"
    assert receipts_dir("/uploads/") == "/receipts"
    assert receipts_dir("upload") == "receipts"


class FakeLog:
    supports_receipts = True

    def __init__(self, rows):
        self.rows, self.checks, self.since = rows, [], None

    def deliveries(self, pipeline, since):
        self.since = since
        return self.rows

    def record_check(self, **kw):
        self.checks.append(kw)


def test_reconcile_records_checks_but_not_unknown():
    log = FakeLog([dlv(), dlv(sha="", ds="d2"), dlv(sha=SHB, ds="d3")])
    out = reconcile_receipts(
        log, "p", lambda dest, days: {"2026-12-18": line()}, now=NOW)
    assert out == [("d1", "arrived"), ("d2", "unknown"), ("d3", "missing")]
    assert [c["dataset"] for c in log.checks] == ["d1", "d3"]
    assert log.checks[0]["checked_at"] == "2026-12-20T02:00:00Z"
    assert log.checks[0]["check_verdict"] == "arrived"
    assert log.checks[0]["pipeline"] == "p"
    assert log.since == "2026-12-13T02:00:00Z"


def test_reconcile_empty_cases():
    assert reconcile_receipts(None, "p", lambda *a: {}, now=NOW) == []
    assert reconcile_receipts(FakeLog([]), "p", lambda *a: {}, now=NOW) == []
    old = FakeLog([dlv()])
    old.supports_receipts = False
    assert reconcile_receipts(old, "p", lambda *a: {}, now=NOW) == []


def test_reconcile_none_only_when_every_fetch_fails():
    log = FakeLog([dlv(dest="g1"), dlv(dest="g2", ds="d2")])
    fetch = lambda dest, days: ({"2026-12-18": line()} if dest == "g1" else None)
    assert reconcile_receipts(log, "p", fetch, now=NOW) == [("d1", "arrived")]
    assert reconcile_receipts(log, "p", lambda *a: None, now=NOW) is None


def test_bad_sent_at_is_unknown_and_does_not_stop_others():
    bad = dlv(sent="garbage", ds="bad")
    log = FakeLog([bad, dlv()])
    seen = []

    def fetch(dest, days):
        seen.append(days)
        return {"2026-12-18": line()}

    out = reconcile_receipts(log, "p", fetch, now=NOW)
    assert out == [("bad", "unknown"), ("d1", "arrived")]
    assert [c["dataset"] for c in log.checks] == ["d1"]
    assert seen == [["2026-12-18", "2026-12-19"]]
    v, detail = judge(bad, {}, {"2026-12-18"}, NOW)
    assert v == "unknown" and detail == "unreadable sent_at garbage"


def test_late_send_needs_next_day_file_for_missing():
    late = dlv(sent="2026-12-18T23:58:00Z")
    assert judge(late, {}, {"2026-12-18"}, NOW)[0] == "unknown"
    assert judge(late, {}, {"2026-12-18", "2026-12-19"}, NOW)[0] == "missing"
    early = dlv(sent="2026-12-18T12:00:00Z")
    assert judge(early, {}, {"2026-12-18"}, NOW)[0] == "missing"


# ---- final review: H5 (final verdicts not re-recorded), H6 (sha-guarded) ----


def checked(ds, verdict, sha=SHA, sent="2026-12-18T12:00:00Z"):
    return Delivery("p", ds, "gw1", [], sent, "sent", "",
                    "2026-12-19T03:00:00Z", verdict, sha)


def test_final_verdicts_are_not_refetched_or_rerecorded():
    log = FakeLog([checked("a", "arrived", sent="2026-12-15T12:00:00Z"),
                   checked("c", "corrupt", sha=SHB, sent="2026-12-16T12:00:00Z"),
                   checked("m", "missing", sha="c" * 64)])
    seen = []

    def fetch(dest, days):
        seen.append(days)
        return {"2026-12-18": line(sha="c" * 64)}

    out = reconcile_receipts(log, "p", fetch, now=NOW)
    assert seen == [["2026-12-18", "2026-12-19"]]   # only m's days
    assert [c["dataset"] for c in log.checks] == ["m"]
    assert sorted(out) == [("a", "arrived"), ("c", "corrupt"), ("m", "arrived")]


def test_only_final_rows_fetch_nothing():
    log = FakeLog([checked("a", "arrived")])
    called = []
    out = reconcile_receipts(log, "p", lambda *a: called.append(a), now=NOW)
    assert called == [] and log.checks == []
    assert out == [("a", "arrived")]


def test_reconcile_passes_the_judged_sha():
    log = FakeLog([dlv()])
    reconcile_receipts(log, "p", lambda d, days: {"2026-12-18": line()}, now=NOW)
    assert log.checks[0]["sha256"] == SHA


def test_resend_between_judge_and_record_stays_unchecked(tmp_path):
    from hs_uploader.watermark.sqlite import SqliteWatermarkStore
    store = SqliteWatermarkStore(tmp_path / "wm.db")
    store.record_delivery(pipeline="p", dataset="a.tbz", dest_id="gw1",
                          files=[("/a.tbz", 10)], sent_at="2026-12-18T12:00:00Z",
                          verdict="sent", sha256=SHA)

    def fetch(dest, days):
        # a same-name resend with new content lands while we judge
        store.record_delivery(pipeline="p", dataset="a.tbz", dest_id="gw1",
                              files=[("/a.tbz", 11)],
                              sent_at="2026-12-18T12:30:00Z",
                              verdict="sent", sha256=SHB)
        return {"2026-12-18": line()}

    reconcile_receipts(store, "p", fetch, now=NOW)
    d = store.deliveries("p", "")[0]
    assert d.sha256 == SHB
    assert (d.checked_at, d.check_verdict) == ("", "")
