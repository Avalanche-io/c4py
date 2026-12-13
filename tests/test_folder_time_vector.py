"""A folder's time is its own: a null folder time stays null.

The fixture ``tests/vectors/folder-time-vector/`` is what c4 core's
``c4 id`` writes (release/1.0.27) for a tree whose folders are dated inside
the epoch second over dated files, with core's description ID; its README
states what every implementation MUST do. Through 1.0.26 c4py filled a null
folder time with the newest time among its descendants, both when computing
a C4 ID and when scanning, so it gave another ID than core's.
"""

from __future__ import annotations

import os
from pathlib import Path

from c4py import scan
from c4py.decoder import loads
from c4py.encoder import dumps
from c4py.entry import is_null_timestamp
from c4py.manifest import _propagate_metadata

VECTOR = Path(__file__).parent / "vectors" / "folder-time-vector"
TEXT = (VECTOR / "tree.c4m").read_text()
ROOT_ID = (VECTOR / "root-id.txt").read_text().strip()
STAMP = 1614834360  # 2021-03-04T05:06:00Z


def folder_times(m):
    return {e.name: e.timestamp for e in m.entries if e.is_dir()}


def test_compute_c4id_is_cores():
    assert str(loads(TEXT).compute_c4id()) == ROOT_ID


def test_canonicalize_keeps_null_folder_times():
    m = loads(TEXT).copy()
    _propagate_metadata(m.entries)
    times = folder_times(m)
    assert set(times) == {"sub/", "deep/"}
    for name, t in times.items():
        assert is_null_timestamp(t), f"{name} took {t} from its children"


def test_decode_encode_is_cores_bytes():
    assert dumps(loads(TEXT)) == TEXT


def test_scan_is_cores(tmp_path: Path):
    root = tmp_path / "t"
    for rel, body in {"a": "top\n", "sub/b": "in sub\n", "sub/deep/c": "deep\n"}.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(body)
        os.chmod(p, 0o644)
        os.utime(p, (STAMP, STAMP))
    for d in (root / "sub" / "deep", root / "sub"):
        os.utime(d, (0, 0))  # inside the epoch second: null
    os.utime(root, (STAMP, STAMP))
    m = scan(root)
    times = folder_times(m)
    for name in ("sub/", "deep/"):
        assert is_null_timestamp(times[name]), f"the scan gave {name} {times[name]}"
    assert str(m.compute_c4id()) == ROOT_ID
    assert dumps(m) == TEXT
