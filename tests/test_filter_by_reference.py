"""filter and apply_patch never take a folder given as one line for empty.

A folder line with a C4 ID and no children listed carries the folder by
reference: what it holds is in its listing, in a store c4py doesn't read. A
filter keeps that line as stated when it selects everything in the folder,
leaves it out when it can select nothing there, and otherwise refuses, naming
the folder. apply_patch refuses to change something under one.

Through 1.0.28 a selected one came out empty, what was selected inside one
was left out, and a patch's own lines were taken for all such a folder held.

Trees are scanned by the library; a one-level form is the scan's top-level
entries, as ``c4 cat`` writes them.
"""

from __future__ import annotations

import os
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path

import pytest

import c4py.manifest as manifest_mod
from c4py import apply_patch, loads, patch_diff, scan
from c4py.encoder import dumps
from c4py.manifest import Manifest

T = 1767344640  # 2026-01-02T09:04:00Z
CLOCK = datetime(2026, 12, 12, 10, 0, 0, tzinfo=timezone.utc)
TREE = ("top.txt", "other/o.txt", "sub/b.txt", "sub/deep/c.txt")


def _scan(root: Path, files: tuple[str, ...]) -> Manifest:
    for rel in files:
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(rel)
    for p in sorted(root.rglob("*"), key=lambda q: -len(q.parts)):
        os.utime(p, (T, T))
    return scan(root)


def _fold(m: Manifest, *folders: str) -> Manifest:
    """m with each named folder as its line alone."""
    return Manifest(entries=[
        deepcopy(e) for p, e in m.flat_entries()
        if not any(p.startswith(f + "/") for f in folders)
    ])


@pytest.fixture
def whole(tmp_path, monkeypatch) -> Manifest:
    monkeypatch.setattr(manifest_mod, "_filter_now", lambda: CLOCK)
    return _scan(tmp_path / "t", TREE)


# Every pattern is also asked of the whole description: where the one-line
# form is not refused, its answer is the whole one's with the folder folded.
@pytest.mark.parametrize("pattern,kept", [
    ("*", ["top.txt", "other", "sub"]),
    ("sub*", ["sub"]),
    ("s*", ["sub"]),
    ("sub/*", ["sub"]),
    ("top.txt", ["top.txt"]),
    ("t*", ["top.txt"]),
    ("sub", ["sub"]),  # the folder's own line, nothing in it: an empty folder
    ("nothing", []),
    ("sub/", []),
])
def test_a_folder_wholly_selected_or_out_of_reach(whole, pattern, kept):
    one = _fold(whole, "sub", "other")
    got = one.filter(pattern)
    assert [p for p, _ in got.flat_entries()] == kept
    assert dumps(got) == dumps(_fold(whole.filter(pattern), "sub", "other"))


@pytest.mark.parametrize("pattern", ["sub/b.txt", "sub/deep/*", "s*.txt", "sub/?*", "[s]ub"])
def test_a_pattern_that_may_reach_inside_is_refused(whole, pattern):
    one = _fold(whole, "sub")
    with pytest.raises(ValueError, match="filter can't look inside 1 folder") as exc:
        one.filter(pattern)
    assert "\n  sub/: c4" in str(exc.value)


def test_a_folder_further_down_is_named_by_its_full_path(whole):
    one = _fold(whole, "sub/deep")
    with pytest.raises(ValueError, match="\n  sub/deep/: c4"):
        one.filter("*.txt")
    got = one.filter("sub/deep*")
    assert dumps(got) == dumps(_fold(whole.filter("sub/deep*"), "sub/deep"))
    assert dumps(one.filter("sub/b*")) == dumps(whole.filter("sub/b*"))


def test_a_predicate_may_always_reach_inside(whole):
    one = _fold(whole, "sub", "other")
    with pytest.raises(ValueError, match="2 folders") as exc:
        one.filter(lambda p, e: p == "top.txt")
    assert "\n  other/: c4" in str(exc.value) and "\n  sub/: c4" in str(exc.value)


def test_an_empty_folder_and_one_with_no_c4_id_are_not_in_the_way(tmp_path, whole):
    (tmp_path / "e" / "empty").mkdir(parents=True)
    m = _scan(tmp_path / "e", ("a.txt",))
    assert [p for p, _ in m.filter("*.txt").flat_entries()] == ["a.txt"]
    one = _fold(whole, "sub", "other")
    for e in one.entries:
        if e.is_dir():
            e.c4id = None
    assert [p for p, _ in one.filter("*.txt").flat_entries()] == ["top.txt"]


def test_apply_patch_refuses_to_change_what_it_cant_see(tmp_path, whole):
    after = _scan(tmp_path / "after", (*TREE, "sub/deep/new.txt"))
    patch = loads(patch_diff(whole, after))
    assert dumps(apply_patch(whole, patch)) == dumps(after)
    for folded, named in (("sub", "sub/"), ("sub/deep", "sub/deep/")):
        with pytest.raises(ValueError, match="apply_patch can't look inside 1 folder") as exc:
            apply_patch(_fold(whole, folded), patch)
        assert f"\n  {named}: c4" in str(exc.value)
    # Removed whole, by its line, it needs no look inside.
    one = _fold(whole, "sub")
    gone = apply_patch(one, [deepcopy(e) for e in one.entries if e.name == "sub/"])
    assert [p for p, _ in gone.flat_entries()] == ["top.txt", "other", "other/o.txt"]
