"""reconcile refuses, before it touches the folder, what it can't carry out.

Two refusals, both raised as ValueError before anything is removed, created
or changed:

- **A c4m that names an external base** (a first-line bare C4 ID), with any
  number of sections. reconcile reads no store for a base, so it can't know
  the tree the description means; it names the base. Through 1.0.26 it took
  the sections for the whole tree and deleted every file only the base
  holds, and reported success.
- **Missing content:** a file to create or update whose content the store
  doesn't hold. reconcile names each missing C4 ID with its path. Through
  1.0.26 it planned nothing for that file, still ran every removal, and
  returned a result with no error: renumbering 100 frames by one with an
  empty store deleted the first frame's only copy.

Real runs in temporary folders. The base cases read the shared
chain-base-vector (tests/vectors/chain-base-vector, a byte-identical copy of
the Go reference's c4m/testdata/chain-base-vector).
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from c4py import Workspace, identify_bytes, scan
from c4py.reconcile import reconcile
from c4py.store import FSStore

VECTOR = Path(__file__).parent / "vectors" / "chain-base-vector"
BASE_ID = (VECTOR / "base-id.txt").read_text().strip()


def _write(folder: Path, files: dict[str, bytes]) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        (folder / name).write_bytes(data)
    return folder


def _snapshot(folder: Path) -> dict[str, bytes]:
    return {p.name: p.read_bytes() for p in sorted(folder.iterdir()) if p.is_file()}


# The full state chain2.c4m describes (t2 of the vector).
T2 = {"in.txt": b"in\n", "a.txt": b"a\n", "b.txt": b"b\n"}


@pytest.mark.parametrize("name", ["d1.c4m", "chain2.c4m"])
def test_reconcile_refuses_a_based_c4m(tmp_path, name):
    folder = _write(tmp_path / "work", T2)
    before = _snapshot(folder)
    store = FSStore(tmp_path / "store")
    raised = None
    try:
        reconcile(str(VECTOR / name), folder, store=store)
    except ValueError as e:
        raised = e
    gone = sorted(set(before) - set(_snapshot(folder)))
    assert _snapshot(folder) == before, f"the folder changed: {gone} removed"
    assert raised is not None and BASE_ID in str(raised), f"no refusal naming the base: {raised!r}"


@pytest.mark.parametrize("name", ["d1.c4m", "chain2.c4m"])
def test_reconcile_dry_run_refuses_a_based_c4m(tmp_path, name):
    folder = _write(tmp_path / "work", T2)
    with pytest.raises(ValueError) as exc:
        reconcile(str(VECTOR / name), folder, store=FSStore(tmp_path / "store"), dry_run=True)
    assert BASE_ID in str(exc.value)


@pytest.mark.parametrize("name", ["d1.c4m", "chain2.c4m"])
def test_workspace_checkout_refuses_a_based_c4m(tmp_path, name):
    folder = _write(tmp_path / "work", T2)
    before = _snapshot(folder)
    ws = Workspace(folder, store=FSStore(tmp_path / "store"))
    with pytest.raises(ValueError) as exc:
        ws.checkout(str(VECTOR / name))
    assert BASE_ID in str(exc.value)
    assert {k: v for k, v in _snapshot(folder).items() if not k.startswith(".")} == before


def _renumber(tmp_path: Path) -> tuple[Path, Path]:
    """shot.0001-0100 becomes shot.0002-0101, same contents, shifted."""
    frames = {i: f"frame {i}\n".encode() for i in range(1, 101)}
    before = _write(tmp_path / "before", {f"shot.{i:04d}.exr": b for i, b in frames.items()})
    after = _write(tmp_path / "after", {f"shot.{i + 1:04d}.exr": b for i, b in frames.items()})
    return before, after


def _swap(tmp_path: Path) -> tuple[Path, Path]:
    before = _write(tmp_path / "before", {"a.txt": b"A\n", "b.txt": b"B\n"})
    after = _write(tmp_path / "after", {"a.txt": b"B\n", "b.txt": b"A\n"})
    return before, after


@pytest.mark.parametrize("case", [_renumber, _swap], ids=["renumber", "swap"])
def test_reconcile_refuses_missing_content_before_touching(tmp_path, case):
    before, after = case(tmp_path)
    # Since 1.0.28 reconcile takes content the folder already holds from the
    # folder, so the renumber and the swap need nothing from the store; one
    # file whose bytes are nowhere makes the content missing.
    (after / "new.exr").write_bytes(b"in no folder and no store\n")
    target = scan(after)
    work = tmp_path / "work"
    shutil.copytree(before, work)
    snap = _snapshot(work)
    store = FSStore(tmp_path / "empty-store")
    raised = None
    try:
        reconcile(target, work, store=store)
    except ValueError as e:
        raised = e
    gone = sorted(set(snap) - set(_snapshot(work)))
    assert _snapshot(work) == snap, f"the folder changed: {gone} removed"
    assert raised is not None, "no refusal: reconcile returned as if it had carried out the plan"
    msg = str(raised)
    # Each missing C4 ID is named, with its path.
    for rel, entry in target.flat_entries():
        if entry.is_dir() or entry.c4id is None:
            continue
        if (after / rel).read_bytes() in snap.values():
            continue  # the folder holds it: nothing missing for it
        assert str(entry.c4id) in msg, f"{rel}'s C4 ID is not named"
        assert rel in msg, f"{rel} is not named"


@pytest.mark.parametrize("case", [_renumber, _swap], ids=["renumber", "swap"])
def test_reconcile_with_the_content_reaches_the_target(tmp_path, case):
    before, after = case(tmp_path)
    target = scan(after)
    work = tmp_path / "work"
    shutil.copytree(before, work)
    store = FSStore(tmp_path / "store")
    for side in (before, after):
        for f in side.iterdir():
            with open(f, "rb") as fh:
                store.put(fh)
    res = reconcile(target, work, store=store)
    assert not res.errors
    assert _snapshot(work) == _snapshot(after)


def test_reconcile_needs_no_store_for_files_already_in_place(tmp_path):
    # A folder reconciled to its own scan, with an empty store: every file
    # already holds its content, nothing is missing, nothing changes.
    folder = _write(tmp_path / "work", {"a.txt": b"A\n", "b.txt": b"B\n"})
    target = scan(folder)
    snap = _snapshot(folder)
    res = reconcile(target, folder, store=FSStore(tmp_path / "empty-store"))
    assert not res.errors
    assert _snapshot(folder) == snap


def _tree(tmp_path: Path) -> Path:
    root = tmp_path / "tree"
    _write(root, {"top.txt": b"top\n"})
    _write(root / "sub", {"x.txt": b"x\n", "y.txt": b"y\n"})
    (root / "empty").mkdir()
    return root


def _drop_children(manifest, folder: str):
    """The manifest with *folder*'s children left out, its line (and C4 ID)
    kept: the folder carried by reference, as `c4 cat <ID>` writes it."""
    entries = manifest.entries
    out, skip_depth = [], None
    for entry in entries:
        if skip_depth is not None:
            if entry.depth > skip_depth:
                continue
            skip_depth = None
        out.append(entry)
        if entry.is_dir() and entry.name == folder:
            skip_depth = entry.depth
    manifest.entries = out
    return manifest


def _all_files(folder: Path) -> dict[str, bytes]:
    files = sorted(p for p in folder.rglob("*") if p.is_file())
    return {str(p.relative_to(folder)): p.read_bytes() for p in files}


def test_reconcile_refuses_a_folder_carried_by_reference(tmp_path):
    root = _tree(tmp_path)
    target = _drop_children(scan(root), "sub/")
    sub = next(e for e in target.entries if e.name == "sub/")
    store = FSStore(tmp_path / "store")
    for f in root.rglob("*"):
        if f.is_file():
            with open(f, "rb") as fh:
                store.put(fh)
    before = _all_files(root)
    raised = None
    try:
        reconcile(target, root, store=store)
    except ValueError as e:
        raised = e
    gone = sorted(set(before) - set(_all_files(root)))
    assert _all_files(root) == before, f"the folder changed: {gone} removed"
    assert raised is not None, "no refusal"
    assert "sub" in str(raised) and str(sub.c4id) in str(raised)


def test_reconcile_refuses_a_folder_nobody_listed(tmp_path):
    root = _tree(tmp_path)
    target = _drop_children(scan(root), "sub/")
    sub = next(e for e in target.entries if e.name == "sub/")
    sub.c4id = None
    sub.size = -1
    before = _all_files(root)
    with pytest.raises(ValueError, match="sub"):
        reconcile(target, root, store=FSStore(tmp_path / "store"))
    assert _all_files(root) == before


def test_reconcile_takes_an_empty_folder_as_empty(tmp_path):
    # The control: a folder written as empty (the empty listing's ID) is
    # complete, and the tree reconciles onto a copy of itself untouched.
    root = _tree(tmp_path)
    target = scan(root)
    empty = next(e for e in target.entries if e.name == "empty/")
    assert empty.c4id is not None
    work = tmp_path / "work"
    shutil.copytree(root, work)
    res = reconcile(target, work, store=FSStore(tmp_path / "store"))
    assert not res.errors
    assert _all_files(work) == _all_files(root)
    assert (work / "empty").is_dir()


def test_reconcile_refuses_a_folded_range_in_the_same_check(tmp_path):
    # The folded range's refusal (f136482) goes through the one check: it
    # still names the range and still changes nothing.
    folded = Path(__file__).parent / "vectors" / "folded-range-refusal" / "A-folded.c4m"
    folder = _write(tmp_path / "work", {"keep.txt": b"keep\n"})
    with pytest.raises(ValueError, match="can't write a folded range"):
        reconcile(str(folded), folder, store=FSStore(tmp_path / "store"))
    assert _snapshot(folder) == {"keep.txt": b"keep\n"}



def test_a_dry_run_lists_missing_content_without_raising(tmp_path):
    # The module's promise: "If the store is missing any required objects
    # the caller gets a clear list of what is absent so it can be fetched
    # before retrying." A dry run returns that list on the plan, and
    # changes nothing; only a run that would change the folder refuses.
    before, after = _swap(tmp_path)
    (after / "new.txt").write_bytes(b"in no folder and no store\n")
    work = tmp_path / "work"
    shutil.copytree(before, work)
    snap = _snapshot(work)
    plan = reconcile(scan(after), work, store=FSStore(tmp_path / "empty-store"), dry_run=True)
    assert [str(c) for c in plan.missing] == [str(identify_bytes(b"in no folder and no store\n"))]
    assert _snapshot(work) == snap


def test_reconcile_takes_an_unidentified_empty_folder_as_empty(tmp_path):
    # A folder with no C4 ID and size 0 was observed empty (a metadata scan,
    # as the Go reference's `c4 id -m m` writes one): complete, not refused.
    root = _tree(tmp_path)
    target = scan(root)
    empty = next(e for e in target.entries if e.name == "empty/")
    empty.c4id = None
    empty.size = 0
    work = tmp_path / "work"
    shutil.copytree(root, work)
    res = reconcile(target, work, store=FSStore(tmp_path / "store"))
    assert not res.errors
    assert _all_files(work) == _all_files(root)
