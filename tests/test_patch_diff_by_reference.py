"""patch_diff never compares a folder it can't look inside.

A folder line with no children listed under it carries the folder by
reference: its listing lives under its C4 ID, in a store c4py doesn't read
(``c4 cat <ID>`` writes a description in that one-level form). patch_diff
compares the children of a folder both sides hold, so through 1.0.27 a
folder carried by reference was compared as if it were empty:

- A one-level, B whole: the patch restated the subfolder's unchanged file,
  which reads as its removal; A plus the patch was neither A nor B, and
  reconcile made the folder that;
- A whole, A one-level (one tree, two descriptions): the patch removed a
  file.

Now it refuses, naming each such folder, when both sides hold the folder
and they are not the same folder by reference (one C4 ID on both sides). A
folder only one side holds is added or removed whole, by its line.

Every tree here is scanned from real folders; a one-level form is the
scan's top-level entries, as ``c4 cat`` writes them.
"""

from __future__ import annotations

import os
import shutil
from copy import deepcopy
from pathlib import Path

import pytest

from c4py import dumps, loads, patch_diff, reconcile, scan
from c4py.manifest import Manifest
from c4py.store import FSStore

T = 1767225600  # 2026-01-01T00:00:00Z
A_FILES = {"one.txt": b"a", "two.txt": b"t", "sub/s.txt": b"s"}
B_FILES = {"one.txt": b"changed", "two.txt": b"t", "sub/s.txt": b"s", "sub/new.txt": b"n"}


def _tree(folder: Path, files: dict[str, bytes]) -> Path:
    for rel, data in files.items():
        p = folder / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    for p in sorted(folder.rglob("*"), key=lambda q: -len(q.parts)):
        os.utime(p, (T, T))
    os.utime(folder, (T, T))
    return folder


def _one_level(m: Manifest) -> Manifest:
    """The top-level lines alone: every subfolder carried by reference."""
    return Manifest(entries=[deepcopy(e) for e in m.entries if e.depth == 0])


def _contents(folder: Path) -> dict[str, bytes | None]:
    return {
        p.relative_to(folder).as_posix(): (p.read_bytes() if p.is_file() else None)
        for p in sorted(folder.rglob("*"))
    }


@pytest.fixture()
def w(tmp_path: Path) -> dict:
    store = FSStore(tmp_path / "store")
    a = scan(_tree(tmp_path / "A", A_FILES), store=store)
    b = scan(_tree(tmp_path / "B", B_FILES), store=store)
    return {"a": a, "b": b, "a1": _one_level(a), "b1": _one_level(b),
            "store": store, "tmp": tmp_path}


@pytest.mark.parametrize(
    "old,new",
    [("a1", "b"), ("a", "b1"), ("a1", "b1"), ("a", "a1"), ("a1", "a")],
)
def test_a_folder_carried_by_reference_is_refused(w: dict, old: str, new: str) -> None:
    with pytest.raises(ValueError) as exc:
        patch_diff(w[old], w[new])
    text = str(exc.value)
    assert "carried by reference" in text, text
    assert "  sub/: c4" in text, text


def test_the_refusal_names_a_folder_never_listed(w: dict) -> None:
    a1 = _one_level(w["a"])
    sub = next(e for e in a1.entries if e.name == "sub/")
    sub.c4id = None  # nobody listed it: no ID, a size not 0
    with pytest.raises(ValueError, match="sub/: no C4 ID, size unknown"):
        patch_diff(a1, w["b"])


def test_the_same_folder_by_reference_on_both_sides_needs_no_look_inside(w: dict) -> None:
    assert patch_diff(w["a1"], w["a1"]) == ""
    assert patch_diff(w["b1"], w["b1"]) == ""


def test_a_folder_by_reference_only_one_side_holds_is_written_by_its_line(w: dict) -> None:
    gone = Manifest(entries=[deepcopy(e) for e in w["a1"].entries if e.name != "sub/"])
    removed = patch_diff(w["a1"], gone)
    assert [ln.split()[-2] for ln in removed.splitlines()[1:]] == ["sub/"]
    added = patch_diff(gone, w["a1"])
    assert [ln.split()[-2] for ln in added.splitlines()[1:]] == ["sub/"]


def test_whole_sides_still_diff_and_apply_to_b(w: dict) -> None:
    dest = w["tmp"] / "dest"
    shutil.copytree(w["tmp"] / "A", dest)
    reconcile(loads(dumps(w["a"]) + patch_diff(w["a"], w["b"])), dest, store=w["store"])
    assert _contents(dest) == _contents(w["tmp"] / "B")
