"""merge held byte for byte to the shared merge vector.

tests/vectors/merge-vector is copied byte-identical from c4 core's
c4m/testdata/merge-vector: two inputs per case, and what core's Merge gives
with the merge's time at 2026-01-05T12:00:00Z (merged.c4m, and the
conflicts in conflicts.txt).

Through 1.0.26 merge reported no file-and-folder clash, took two files whose
C4 IDs are null for the same change, and left a folder it changed with one
input's size and C4 ID. Through 1.0.28 a folder unchanged from the remote side
alone took the merge's time (remote-holds-more).
"""

from __future__ import annotations

import importlib
from datetime import datetime, timezone
from pathlib import Path

import pytest

from c4py import loads
from c4py.diff import merge
from c4py.encoder import dumps
from c4py.entry import Entry
from c4py.manifest import Manifest

# c4py exports a function named diff, which shadows the module of that name.
diff_mod = importlib.import_module("c4py.diff")

VECTOR = Path(__file__).parent / "vectors" / "merge-vector"
CLOCK = datetime(2026, 1, 5, 12, 0, 0, tzinfo=timezone.utc)
CASES = sorted(d.name for d in VECTOR.iterdir() if (d / "local.c4m").exists())


@pytest.fixture(autouse=True)
def pinned_clock(monkeypatch):
    monkeypatch.setattr(diff_mod, "_merge_now", lambda: CLOCK)


def conflict_lines(conflicts) -> str:
    def name(e):
        return e.name if e is not None else "-"
    lines = sorted(
        f"{c.path} local={name(c.local_entry)} remote={name(c.remote_entry)}" for c in conflicts
    )
    return "".join(line + "\n" for line in lines)


def test_has_every_case():
    assert CASES == [
        "content", "flat-add", "folder-both-add", "kind-deep",
        "kind-dir-file", "kind-file-dir", "nested",
        "null-id", "null-id-hardlink", "null-id-swapped", "remote-holds-more",
    ]


@pytest.mark.parametrize("case", CASES)
def test_merge_vector(case):
    d = VECTOR / case
    local = loads((d / "local.c4m").read_text())
    remote = loads((d / "remote.c4m").read_text())
    merged, conflicts = merge(None, local, remote)
    assert conflict_lines(conflicts) == (d / "conflicts.txt").read_text()
    assert dumps(merged) == (d / "merged.c4m").read_text()


def _side(size: int, ts: int) -> Manifest:
    m = Manifest()
    m.entries.append(Entry(name="a.txt", mode=0o644, size=size,
                           timestamp=datetime.fromtimestamp(ts, timezone.utc)))
    return m


def test_two_null_id_files_with_different_lines_are_a_conflict():
    """A file whose C4 ID is null names no content, so two such files are the
    same change only when their lines are identical: a null is "not known",
    never "the same". Both sides change a null-ID file's size here: a
    conflict, both versions kept."""
    merged, conflicts = merge(
        _side(10, 1_700_000_000), _side(20, 1_700_000_100), _side(30, 1_700_000_200)
    )
    assert [c.path for c in conflicts] == ["a.txt"]
    assert {e.name: e.size for e in merged.entries} == {"a.txt": 30, "a.txt.conflict": 20}

    same, conflicts = merge(
        _side(10, 1_700_000_000), _side(20, 1_700_000_100), _side(20, 1_700_000_100)
    )
    assert conflicts == []
    assert [e.size for e in same.entries] == [20]


def test_a_folder_carried_by_reference_keeps_its_line():
    """A folder line with a C4 ID and no children listed keeps its line:
    there is nothing under it to derive from."""
    from c4py.id import identify_bytes
    listing = identify_bytes(b"a listing")
    local = Manifest()
    when = datetime.fromtimestamp(1_700_000_000, timezone.utc)
    local.entries.append(
        Entry(name="ref/", mode=0o40755, size=300, timestamp=when, c4id=listing)
    )
    local.entries.append(Entry(name="l.txt", mode=0o644, size=0, timestamp=when))
    remote = Manifest()
    remote.entries.append(Entry(name="r.txt", mode=0o644, size=0,
                                timestamp=datetime.fromtimestamp(1_700_000_100, timezone.utc)))
    merged, _ = merge(None, local, remote)
    ref = next(e for e in merged.entries if e.name == "ref/")
    assert (ref.c4id, ref.size, ref.timestamp) == (listing, 300, when)
