"""psws_listing tests — pure functions, no network, no subprocess."""

from __future__ import annotations

from hs_uploader.transports.psws_listing import (
    ListingVerdict,
    compare,
    parse_ls_l,
    remote_dirs,
)

# Captured on SIGMA 12-18.
ENTRY = "-rwxr-xr-x    ? 9032     1020      1117530 Dec 12 21:02 magData/OBS2026-12-12T00:00.zip"


def test_parse_reads_size_and_path_with_question_mark_linkcount():
    assert parse_ls_l(ENTRY + "\n") == {"magData/OBS2026-12-12T00:00.zip": 1117530}


def test_parse_skips_directories():
    out = (
        "drwxr-xr-x    ? 9032     1020      4096 Dec 12 21:02 magData\n"
        + ENTRY + "\n"
    )
    assert parse_ls_l(out) == {"magData/OBS2026-12-12T00:00.zip": 1117530}


def test_parse_ignores_echo_and_warnings():
    out = (
        "sftp> ls -l magData\n"
        "\n"
        "Warning: Permanently added 'host' (ED25519) to the list of known hosts.\n"
        + ENTRY + "\n"
    )
    assert parse_ls_l(out) == {"magData/OBS2026-12-12T00:00.zip": 1117530}


def test_compare_all_present_is_arrived():
    v = compare(
        sent=[("a/b", 10), ("a/c", 5)],
        seen={"a/b": 10, "a/c": 5},
        dirs=["a"],
    )
    assert v.verdict == "arrived"
    assert v.missing == ()
    assert v.short == ()
    assert v.extra == ()


def test_compare_missing_file():
    v = compare(sent=[("a/b", 10)], seen={}, dirs=["a"])
    assert v.verdict == "missing"
    assert v.missing == ("a/b",)


def test_compare_size_mismatch_is_short():
    v = compare(sent=[("a/b", 10)], seen={"a/b": 7}, dirs=["a"])
    assert v.verdict == "short"
    assert v.short == (("a/b", 10, 7),)


def test_extra_remote_file_is_commission_not_failure():
    v = compare(
        sent=[("a/b", 10)],
        seen={"a/b": 10, "a/old": 3},
        dirs=["a"],
    )
    assert v.verdict == "arrived"
    assert v.extra == ("a/old",)


def test_extra_outside_dirs_is_ignored():
    v = compare(
        sent=[("a/b", 10)],
        seen={"a/b": 10, "z/old": 3},
        dirs=["a"],
    )
    assert v.extra == ()


def test_missing_outranks_short():
    v = compare(
        sent=[("a/b", 10), ("a/c", 10)],
        seen={"a/b": 7},
        dirs=["a"],
    )
    assert v.verdict == "missing"
    assert v.missing == ("a/c",)
    assert v.short == (("a/b", 10, 7),)


def test_reason_is_one_line_summary():
    v = ListingVerdict(
        verdict="missing",
        missing=("a/b",),
        short=(),
        extra=(),
    )
    assert v.reason() == "missing 1 (a/b); short 0; extra 0"


def test_remote_dirs_distinct_sorted():
    files = [("b/x", 1), ("a/y", 2), ("b/z", 3), ("top.zip", 4)]
    assert remote_dirs(files) == ["", "a", "b"]
