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


def test_parse_year_instead_of_time_form():
    out = "-rw-r--r--    ? 1 2  42 Dec 12  2025 a/old.zip\n"
    assert parse_ls_l(out) == {"a/old.zip": 42}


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


def test_missing_and_short_follow_sent_order():
    v = compare(
        sent=[("a/z", 10), ("a/b", 10), ("a/y", 4), ("a/c", 4)],
        seen={"a/y": 9, "a/c": 8},
        dirs=["a"],
    )
    assert v.missing == ("a/z", "a/b")
    assert v.short == (("a/y", 4, 9), ("a/c", 4, 8))


def test_extra_comes_back_sorted():
    v = compare(
        sent=[("a/b", 1)],
        seen={"a/b": 1, "a/zz": 1, "a/aa": 1, "a/mm": 1},
        dirs=["a"],
    )
    assert v.extra == ("a/aa", "a/mm", "a/zz")


def test_reason_short_and_extra_both_populated():
    v = ListingVerdict(
        verdict="short",
        missing=(),
        short=(("a/b", 10, 7),),
        extra=("a/old",),
    )
    assert v.reason() == "missing 0; short 1 (a/b); extra 1 (a/old)"


def test_reason_several_paths():
    v = ListingVerdict(
        verdict="missing",
        missing=("a/x", "a/y"),
        short=(("a/s", 2, 1), ("a/t", 2, 1)),
        extra=("a/o1", "a/o2"),
    )
    assert v.reason() == (
        "missing 2 (a/x, a/y); short 2 (a/s, a/t); extra 2 (a/o1, a/o2)"
    )


def test_reason_caps_each_list_at_three_then_counts_rest():
    missing = tuple(f"d/f{i:02d}" for i in range(7))
    v = ListingVerdict(verdict="missing", missing=missing, short=(), extra=())
    assert v.reason() == "missing 7 (d/f00, d/f01, d/f02, +4 more); short 0; extra 0"


def test_reason_cap_is_one_line_for_a_whole_day_missing():
    missing = tuple(f"OBS2026-12-12T00-00/ch{i:03d}.h5" for i in range(400))
    v = ListingVerdict(verdict="missing", missing=missing, short=(), extra=())
    line = v.reason()
    assert "\n" not in line
    assert len(line) < 200
    assert line.startswith("missing 400 (")
    assert line.endswith("+397 more); short 0; extra 0")


def test_remote_dirs_distinct_sorted():
    files = [("b/x", 1), ("a/y", 2), ("b/z", 3), ("top.zip", 4)]
    assert remote_dirs(files) == ["", "a", "b"]


# Verbatim from SIGMA (OpenSSH_10.0p2, PSWS account S000418), 2026-12-18:
# the batch echo, the "." and ".." entries, a tolerant ``-ls`` of a missing
# directory, and the path prefix ``-n`` puts on every entry.
SIGMA_LNA = """\
sftp> ls -lna OBS2026-12-16T00-00
drwxr-xr-x    ? 9032     1020           53 Dec 16 20:16 OBS2026-12-16T00-00/.
drwxr-xr-x    ? 9032     1020         4096 Dec 17 21:13 OBS2026-12-16T00-00/..
drwxr-xr-x    ? 9032     1020           90 Dec 16 20:16 OBS2026-12-16T00-00/ch0
-rwxr-xr-x    ? 9032     1020         3974 Dec 16 20:16 OBS2026-12-16T00-00/gap_summary.json
sftp> -ls -lna NOPE-DIR
Can't ls: "/S000418/NOPE-DIR" not found
sftp> ls -lna OBS2026-12-16T00-00/ch0
drwxr-xr-x    ? 9032     1020           90 Dec 16 20:16 OBS2026-12-16T00-00/ch0/.
drwxr-xr-x    ? 9032     1020           53 Dec 16 20:16 OBS2026-12-16T00-00/ch0/..
drwxr-xr-x    ? 9032     1020         4096 Dec 16 20:17 OBS2026-12-16T00-00/ch0/2026-12-16T00-00-00
-rwxr-xr-x    ? 9032     1020         2232 Dec 16 20:16 OBS2026-12-16T00-00/ch0/drf_properties.h5
drwxr-xr-x    ? 9032     1020           70 Dec 16 20:17 OBS2026-12-16T00-00/ch0/metadata
-rwxr-xr-x    ? 9032     1020      1117530 Dec 12 21:02 magData/OBS2026-12-12T00:00.zip
"""


def test_parse_sigma_ls_lna_session_verbatim():
    assert parse_ls_l(SIGMA_LNA) == {
        "OBS2026-12-16T00-00/gap_summary.json": 3974,
        "OBS2026-12-16T00-00/ch0/drf_properties.h5": 2232,
        "magData/OBS2026-12-12T00:00.zip": 1117530,
    }


def test_compare_against_sigma_listing():
    sent = [("OBS2026-12-16T00-00/gap_summary.json", 3974),
            ("OBS2026-12-16T00-00/ch0/drf_properties.h5", 2232),
            ("NOPE-DIR/x.bin", 1)]
    got = compare(sent, parse_ls_l(SIGMA_LNA), remote_dirs(sent))
    assert got.verdict == "missing"
    assert got.missing == ("NOPE-DIR/x.bin",)
    assert got.extra == ()
