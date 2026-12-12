"""Manifest.filter gives the c4m of the filesystem holding what it selects.

Every selected entry and every folder above one are kept, each the source's
line. A folder's size and C4 ID are derived from what the result holds; a
folder identical to the source's keeps its stated time, and a folder the
filter changes takes the time of the call; a folder left with nothing is
size 0 with the empty listing's C4 ID. That is the rule the Go reference's
FilterByPath and c4 intersect follow.

Through 1.0.26 filter kept only the selected entries, at their depths, with
none of the folders above them, so the written c4m read back at other
paths: an entry under a file, under no folder, or (with a predicate that
kept a folder and a deeper file) silently under that other folder. Each
test therefore compares the paths the filter meant with the paths its
written text reads back at, not only the shape of the tree.

Real trees with settled times, scanned by the library.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path

import pytest

import c4py.manifest as manifest_mod
from c4py import loads, scan
from c4py.encoder import dumps

FILE_TIME = 1767344640  # 2026-01-02T09:04:00Z
DIR_TIME = 1735693260  # 2025-01-01T01:01:00Z
CLOCK = datetime(2026, 12, 12, 10, 0, 0, tzinfo=timezone.utc)

TREE = {
    "top.exr": b"t\n",
    "docs/readme.txt": b"r\n",
    "shots/s010/a.exr": b"a\n",
    "shots/s010/b.exr": b"b\n",
    "shots/s020/c.exr": b"c\n",
}


def _tree(root: Path, files: dict[str, bytes]) -> Path:
    root.mkdir(parents=True)
    for rel, data in files.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    for p in sorted(root.rglob("*"), key=lambda q: -len(q.parts)):
        t = DIR_TIME if p.is_dir() else FILE_TIME
        os.utime(p, (t, t))
    return root


@pytest.fixture
def clock(monkeypatch):
    monkeypatch.setattr(manifest_mod, "_filter_now", lambda: CLOCK.replace(microsecond=300000))


def _paths(m) -> list[str]:
    return sorted(p for p, _ in m.flat_entries())


def _reads_back_as_meant(r, meant: list[str]) -> str:
    assert _paths(r) == sorted(meant)
    text = dumps(r)
    assert _paths(loads(text)) == sorted(meant), text
    return text


def _is_a_scan_of(tmp_path: Path, r, kept: dict[str, bytes]) -> None:
    """The result is what a scan of a real tree holding exactly the kept files
    gives, each folder at the time the result states."""
    root = _tree(tmp_path / "kept", kept)
    for p, e in r.flat_entries():
        if e.is_dir():
            t = e.timestamp.timestamp()
            os.utime(root / p, (t, t))
    assert dumps(scan(root)) == dumps(r)


def test_a_deep_match_keeps_its_ancestors(tmp_path, clock):
    src = scan(_tree(tmp_path / "src", TREE))
    r = src.filter("*.exr")
    _reads_back_as_meant(
        r,
        [
            "top.exr",
            "shots",
            "shots/s010",
            "shots/s010/a.exr",
            "shots/s010/b.exr",
            "shots/s020",
            "shots/s020/c.exr",
        ],
    )
    _is_a_scan_of(tmp_path, r, {k: v for k, v in TREE.items() if k.endswith(".exr")})
    at = dict(r.flat_entries())
    src_at = dict(src.flat_entries())
    # Every folder holds what it held: each is the source's line, time included.
    for p in ("shots", "shots/s010", "shots/s020"):
        assert at[p] == src_at[p], p


def test_a_changed_folder_is_rederived_at_the_time_of_the_call(tmp_path, clock):
    src = scan(_tree(tmp_path / "src", TREE))
    r = src.filter(lambda p, e: p == "shots/s010/a.exr")
    _reads_back_as_meant(r, ["shots", "shots/s010", "shots/s010/a.exr"])
    _is_a_scan_of(tmp_path, r, {"shots/s010/a.exr": b"a\n"})
    at = dict(r.flat_entries())
    src_at = dict(src.flat_entries())
    for p in ("shots", "shots/s010"):
        assert at[p].mode == src_at[p].mode
        assert at[p].c4id != src_at[p].c4id and at[p].size != src_at[p].size
        assert at[p].timestamp == CLOCK, (p, at[p].timestamp)


def test_a_predicate_keeping_a_folder_and_a_deeper_file_reads_back_where_meant(tmp_path, clock):
    # Through 1.0.26 this read back as docs/a.exr.
    src = scan(_tree(tmp_path / "src", TREE))
    r = src.filter(lambda p, e: p == "docs" or p.endswith("/a.exr"))
    text = _reads_back_as_meant(r, ["docs", "shots", "shots/s010", "shots/s010/a.exr"])
    assert "docs/a.exr" not in _paths(loads(text))
    docs = dict(r.flat_entries())["docs"]
    assert docs.size == 0 and docs.timestamp == CLOCK
    assert str(docs.c4id) == manifest_mod._EMPTY_LISTING_ID


def test_a_glob_on_a_path_keeps_the_subtree(tmp_path, clock):
    src = scan(_tree(tmp_path / "src", TREE))
    r = src.filter("shots/s010*")
    _reads_back_as_meant(r, ["shots", "shots/s010", "shots/s010/a.exr", "shots/s010/b.exr"])
    _is_a_scan_of(tmp_path, r, {k: v for k, v in TREE.items() if k.startswith("shots/s010/")})


def test_selecting_nothing_is_empty(tmp_path, clock):
    src = scan(_tree(tmp_path / "src", TREE))
    assert len(src.filter("*.pdf")) == 0
    assert len(src.filter(lambda p, e: False)) == 0


def test_the_clock_is_read_once(tmp_path, monkeypatch):
    ticks = iter(range(100))
    monkeypatch.setattr(manifest_mod, "_filter_now", lambda: CLOCK.replace(second=next(ticks)))
    src = scan(_tree(tmp_path / "src", TREE))
    at = dict(src.filter(lambda p, e: p == "shots/s010/a.exr").flat_entries())
    assert at["shots"].timestamp == at["shots/s010"].timestamp


def test_the_source_is_not_changed(tmp_path, clock):
    src = scan(_tree(tmp_path / "src", TREE))
    before = dumps(src)
    src.filter(lambda p, e: p == "shots/s010/a.exr")
    assert dumps(src) == before
