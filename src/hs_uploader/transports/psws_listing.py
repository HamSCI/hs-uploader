"""PSWS listing parser and comparer.

Pure functions, no I/O.  The sftp transport runs ``ls -lna`` on each
remote directory it sent into, feeds the output to ``parse_ls_l``, and
asks ``compare`` whether what it sent is what the server now holds.

Verdicts, most severe first:

* ``missing`` — a sent file is absent from the listing;
* ``short``   — a sent file is present with a different size;
* ``arrived`` — every sent file is present at its sent size.

An extra file (one the server holds in a sent directory that this run
did not send) never changes the verdict.  It is reported, nothing more.
Only a directory dataset counts extras, inside its own tree
(``tree_dirs``): a single-file dataset, such as a zip in the shared
``magData/``, shares its directory with every other day's file.
"""

from __future__ import annotations

import posixpath
from collections.abc import Mapping, Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class ListingVerdict:
    verdict: str
    missing: tuple[str, ...]
    short: tuple[tuple[str, int, int], ...]
    extra: tuple[str, ...]

    def reason(self) -> str:
        """One-line summary, e.g. ``missing 1 (a/b); short 0; extra 0``."""
        parts = [
            _tally("missing", self.missing),
            _tally("short", [p for p, _sent, _got in self.short]),
            _tally("extra", self.extra),
        ]
        return "; ".join(parts)


REASON_PATH_CAP = 3


def _tally(label: str, paths: Sequence[str]) -> str:
    """``label N (p1, p2, p3, +K more)``: at most REASON_PATH_CAP paths named."""
    if not paths:
        return f"{label} 0"
    shown = list(paths[:REASON_PATH_CAP])
    rest = len(paths) - len(shown)
    if rest:
        shown.append(f"+{rest} more")
    return f"{label} {len(paths)} ({', '.join(shown)})"


def parse_ls_l(output: str) -> dict[str, int]:
    """Map remote path to size for each regular file in ``ls -l`` output.

    Lines that are not regular-file entries (directories, the echoed
    command, warnings, blank lines) are skipped.
    """
    files: dict[str, int] = {}
    for line in output.splitlines():
        fields = line.split()
        if len(fields) < 9 or not fields[0].startswith("-"):
            continue
        try:
            size = int(fields[4])
        except ValueError:
            continue
        # Runs of spaces in a name collapse here; PSWS names contain no spaces.
        files[" ".join(fields[8:])] = size
    return files


def compare(
    sent: Sequence[tuple[str, int]],
    seen: Mapping[str, int],
    dirs: Sequence[str],
) -> ListingVerdict:
    """Compare what was sent with what the server lists.

    ``missing`` and ``short`` follow the order of ``sent``.  ``extra``
    is the sorted set of seen files, inside one of ``dirs``, that were
    not sent.
    """
    sent_paths = {path for path, _size in sent}
    dir_set = set(dirs)

    missing: list[str] = []
    short: list[tuple[str, int, int]] = []
    for path, size in sent:
        if path not in seen:
            missing.append(path)
        elif seen[path] != size:
            short.append((path, size, seen[path]))

    extra = sorted(
        path
        for path in seen
        if path not in sent_paths and posixpath.dirname(path) in dir_set
    )

    if missing:
        verdict = "missing"
    elif short:
        verdict = "short"
    else:
        verdict = "arrived"

    return ListingVerdict(
        verdict=verdict,
        missing=tuple(missing),
        short=tuple(short),
        extra=tuple(extra),
    )


def remote_dirs(files: Sequence[tuple[str, int]]) -> list[str]:
    """Sorted, distinct parent directories of the sent paths.

    A top-level file contributes ``""``, the remote working directory.
    """
    return sorted({posixpath.dirname(path) for path, _size in files})


def tree_dirs(dataset: str, dirs: Sequence[str]) -> list[str]:
    """The directories of ``dirs`` inside the dataset's own tree.

    A directory dataset sends into ``<remote>/<dataset>`` and below, so each
    of its directories names the dataset as one path component.  A
    single-file dataset (``magData/OBS<date>.zip``) has no tree of its own:
    the result is empty, and ``compare`` then reports no extras.
    """
    return [d for d in dirs if dataset in d.split("/")]
