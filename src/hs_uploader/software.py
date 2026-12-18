"""The software a station's spots name: SigMonD and its release, when known.

wsprnet.org and PSKReporter both ask "what software made this spot?", and
both publish the answer (wsprnet's version column, PSKReporter's statistics
page).  For years every spot from a SigMonD station answered "WD_4.0": a
number frozen in a default, which claimed wsprdaemon 4.0 made spots it did
not make and could not tell one SigMonD release from another.

A SigMonD station records the release it runs in
``/etc/sigmond-appliance/aligned.json``: ``smd align`` writes it
(sigmond ``align_apply.record``), and the drift report and the fleet board
read its ``release`` the same way (sigmond ``drift/source.baseline_of``).
An image that has never been aligned carries only
``/etc/sigmond-appliance/version``, written once at first boot; its first
word is the release the image shipped.

This module reads those two files and nothing else.  A host with neither
file declares nothing, and every caller keeps the string it used before,
so a host that is not a SigMonD station sees no change.

The files are re-read only when they change (a stat per call), so a
station that aligns to a new release reports it on the next upload without
a restart of the uploader.
"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)

SOFTWARE_NAME = "SigMonD"

ALIGNED_RECORD = Path("/etc/sigmond-appliance/aligned.json")
IMAGE_VERSION_FILE = Path("/etc/sigmond-appliance/version")

# sigmond's release tags: v3.99, v3.95.1 (sigmond align.RELEASE_TAG_RE).
_TAG_RE = re.compile(r"^v?(\d+\.\d+(?:\.\d+)?)$")


@dataclass(frozen=True)
class StationSoftware:
    """What this station declares made its spots."""
    name: str        # "SigMonD"
    version: str     # "3.99", "3.95.1", "3.99-rc" for a release candidate

    def wsprnet(self) -> str:
        """wsprnet's ``version`` field: ``SigMonD_3.99``.  The underscore
        follows wsprdaemon's own ``WD_<version>``."""
        return f"{self.name}_{self.version}"

    def pskreporter(self) -> str:
        """PSKReporter's decodingSoftware: ``SigMonD 3.99``.  pskdev.html
        asks for "the name and version of the decoding software"."""
        return f"{self.name} {self.version}"


def _release_from_aligned(path: Path) -> Optional[str]:
    try:
        doc = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(doc, dict):
        return None
    m = _TAG_RE.match(str(doc.get("release") or "").strip())
    if not m:
        return None
    # A release candidate says so: it is not yet the release of that name.
    return m.group(1) + ("-rc" if doc.get("candidate") else "")


def _release_from_image(path: Path) -> Optional[str]:
    try:
        words = path.read_text().split()
    except OSError:
        return None
    m = _TAG_RE.match(words[0]) if words else None
    return m.group(1) if m else None


def read_station_software(aligned: Path = ALIGNED_RECORD,
                          image: Path = IMAGE_VERSION_FILE
                          ) -> Optional[StationSoftware]:
    """The station's declared software, or None when it is not known.

    aligned.json wins: it is rewritten at each alignment, while the image
    version stays what first boot wrote.  Uncached; see
    :func:`station_software` for the cached reader the transports use.
    """
    rel = _release_from_aligned(aligned) or _release_from_image(image)
    return StationSoftware(SOFTWARE_NAME, rel) if rel else None


_cache_lock = threading.Lock()
_cache: dict = {}


def _stamp(path: Path):
    try:
        st = os.stat(path)
    except OSError:
        return None
    return (st.st_mtime_ns, st.st_size, st.st_ino)


def station_software() -> Optional[StationSoftware]:
    """:func:`read_station_software` at the module's paths, re-read only
    when either file's stat changes.  Never raises."""
    aligned, image = ALIGNED_RECORD, IMAGE_VERSION_FILE
    key = (str(aligned), str(image), _stamp(aligned), _stamp(image))
    with _cache_lock:
        if _cache.get("key") == key:
            return _cache["value"]
    try:
        value = read_station_software(aligned, image)
    except Exception as exc:                       # noqa: BLE001
        logger.warning("station software unreadable (%s); declaring none", exc)
        value = None
    with _cache_lock:
        _cache["key"], _cache["value"] = key, value
    return value
