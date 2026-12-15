"""reconcile turns a file into a folder of the same name, and back, in one run.

Through 1.0.26 the plan made every folder before removing anything and
created every file before removing any folder. A file becoming a folder of
the same name hit the file at the mkdir; a folder becoming a file hit the
folder at the create. Either way one run removed the old kind, failed to make
the new one and returned the failures in ``errors``, leaving the name in
neither state; a second run finished the job.

The order now: a non-folder is removed before a folder is made at its path,
and an emptied folder is removed before a file is created at its path.
Nothing else moves.

The trees are the ones the Go reference's kind-change check uses: t0 holds a
file ``x`` and ``keep``; t1 holds a folder ``x/`` with ``y`` in it and the
same ``keep``. Each is a real tree with settled times, scanned by the
library, and each test applies one to a copy of the other.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest

from c4py import scan
from c4py.diff import merge
from c4py.encoder import dumps
from c4py.reconcile import ReconcilePlan, reconcile
from c4py.store import FSStore

FILE_TIME = 1767323040  # 2026-01-02T03:04:00Z
DIR_TIME = 1735693260  # 2025-01-01T01:01:00Z


def _settle(root: Path) -> None:
    """Files at FILE_TIME, folders (the root included) at DIR_TIME."""
    for p in sorted(root.rglob("*"), key=lambda q: -len(q.parts)):
        t = DIR_TIME if p.is_dir() else FILE_TIME
        os.utime(p, (t, t))
    os.utime(root, (DIR_TIME, DIR_TIME))


def _tree(root: Path, files: dict[str, bytes]) -> Path:
    root.mkdir(parents=True)
    for rel, data in files.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    _settle(root)
    return root


T0 = {"x": b"a file named x\n", "keep": b"other\n"}
T1 = {"x/y": b"inside the folder x\n", "keep": b"other\n"}


def _setup(tmp_path: Path, start: dict[str, bytes], target: dict[str, bytes]):
    store = FSStore(tmp_path / "store")
    want = scan(_tree(tmp_path / "target", target), store=store)
    dest = _tree(tmp_path / "dest", start)
    keep_before = os.stat(dest / "keep")
    return want, dest, store, keep_before


def _ops(plan: ReconcilePlan) -> list[tuple[str, str]]:
    return [(op.type, op.path) for op in plan.operations]


def _assert_one_run_reaches(want, dest: Path, store: FSStore, keep_before) -> None:
    result = reconcile(want, dest, store=store)
    assert result.errors == []
    assert dumps(scan(dest)) == dumps(want)
    keep_after = os.stat(dest / "keep")
    assert keep_after.st_ino == keep_before.st_ino
    assert keep_after.st_mtime == keep_before.st_mtime


def test_a_file_becomes_a_folder_of_the_same_name_in_one_run(tmp_path):
    want, dest, store, keep_before = _setup(tmp_path, T0, T1)
    _assert_one_run_reaches(want, dest, store, keep_before)
    assert (dest / "x" / "y").read_bytes() == T1["x/y"]


def test_a_folder_becomes_a_file_of_the_same_name_in_one_run(tmp_path):
    want, dest, store, keep_before = _setup(tmp_path, T1, T0)
    _assert_one_run_reaches(want, dest, store, keep_before)
    assert (dest / "x").read_bytes() == T0["x"]


def test_the_plan_removes_the_file_before_making_the_folder(tmp_path):
    want, dest, store, _ = _setup(tmp_path, T0, T1)
    ops = _ops(reconcile(want, dest, store=store, dry_run=True))
    assert ops == [("remove", "x"), ("mkdir", "x"), ("create", "x/y")]


def test_the_plan_empties_and_removes_the_folder_before_creating_the_file(tmp_path):
    want, dest, store, _ = _setup(tmp_path, T1, T0)
    ops = _ops(reconcile(want, dest, store=store, dry_run=True))
    assert ops == [("remove", "x/y"), ("rmdir", "x"), ("create", "x")]


def test_a_deeper_folder_becomes_a_file(tmp_path):
    # x/ holds a file and a folder with a file in it; all of it goes, deepest
    # first, before the file x is written.
    start = {"x/y": b"y\n", "x/sub/z": b"z\n", "keep": b"other\n"}
    want, dest, store, keep_before = _setup(tmp_path, start, T0)
    ops = _ops(reconcile(want, dest, store=store, dry_run=True))
    assert ops.index(("rmdir", "x")) > ops.index(("rmdir", "x/sub"))
    assert ops.index(("rmdir", "x")) > ops.index(("remove", "x/y"))
    assert ops.index(("rmdir", "x/sub")) > ops.index(("remove", "x/sub/z"))
    assert ops.index(("create", "x")) == ops.index(("rmdir", "x")) + 1
    _assert_one_run_reaches(want, dest, store, keep_before)


def test_a_file_becomes_a_folder_while_its_bytes_move_to_another_name(tmp_path):
    # The file x becomes a folder, and its bytes are the target's z: x is
    # also another entry's source. reconcile writes z from the store, so the
    # bytes survive x's removal.
    target = {"x/y": b"inside the folder x\n", "z": T0["x"], "keep": b"other\n"}
    want, dest, store, keep_before = _setup(tmp_path, T0, target)
    _assert_one_run_reaches(want, dest, store, keep_before)
    assert (dest / "z").read_bytes() == T0["x"]


def test_a_folder_becomes_a_file_while_its_contents_move_to_another_name(tmp_path):
    # The folder x/ becomes a file, and the bytes of x/y are the target's w.
    target = {"x": b"a file named x\n", "w": T1["x/y"], "keep": b"other\n"}
    want, dest, store, keep_before = _setup(tmp_path, T1, target)
    _assert_one_run_reaches(want, dest, store, keep_before)
    assert (dest / "w").read_bytes() == T1["x/y"]


def test_a_folder_becomes_the_file_that_was_inside_it(tmp_path):
    # The bytes of x/y become the file x: the create reads content the
    # removal of x/y has just taken off the disk; the store still holds it.
    target = {"x": T1["x/y"], "keep": b"other\n"}
    want, dest, store, keep_before = _setup(tmp_path, T1, target)
    _assert_one_run_reaches(want, dest, store, keep_before)
    assert (dest / "x").read_bytes() == T1["x/y"]


def test_no_kind_change_keeps_the_released_order(tmp_path):
    # A plain change: one folder made, one file created, one removed, one
    # folder removed. The order is the one 1.0.26 plans.
    start = {"old/f": b"f\n", "gone": b"g\n", "keep": b"other\n"}
    target = {"new/n": b"n\n", "add": b"a\n", "keep": b"other\n"}
    want, dest, store, _ = _setup(tmp_path, start, target)
    ops = _ops(reconcile(want, dest, store=store, dry_run=True))
    assert ops == [
        ("mkdir", "new"),
        ("create", "add"),
        ("create", "new/n"),
        ("remove", "gone"),
        ("remove", "old/f"),
        ("rmdir", "old"),
    ]
    shutil.rmtree(tmp_path / "store")


def _both_names(tmp_path: Path):
    """A description naming x both as a file and as a folder, and its store.

    It is what the three-way merge returns for a kind clash it reports (both
    entries kept, neither renamed): the merge of t0 = {o, x as a file} and
    t1 = {o, x/ = {y}} over no base, as the Go reference's test makes it.
    Until 1.0.28 it was made from a patch made for another state, t0 followed
    by the patch from {o} to t1, which every reader now refuses.
    """
    store = FSStore(tmp_path / "store")
    t0 = scan(_tree(tmp_path / "t0", {"o": b"o\n", "x": b"a file named x\n"}), store=store)
    t1 = scan(_tree(tmp_path / "t1", {"o": b"o\n", "x/y": b"inside the folder x\n"}), store=store)
    m, conflicts = merge(None, t0, t1)
    assert [c.path for c in conflicts] == ["x"]
    named = [(p, e.is_dir()) for p, e in m.flat_entries() if p == "x"]
    assert named == [("x", False), ("x", True)]
    return m, store


@pytest.mark.parametrize(
    "start",
    [{"o": b"o\n", "x/y": b"inside the folder x\n"}, {"o": b"o\n", "x": b"a file named x\n"}],
    ids=["onto-folder-x", "onto-file-x"],
)
@pytest.mark.parametrize("dry_run", [False, True], ids=["run", "dry-run"])
def test_a_name_given_both_as_a_file_and_as_a_folder_is_refused(tmp_path, start, dry_run):
    m, store = _both_names(tmp_path)
    dest = _tree(tmp_path / "dest", start)
    before = dumps(scan(dest))
    with pytest.raises(ValueError) as e:
        reconcile(m, dest, store=store, dry_run=dry_run)
    assert "nothing was written or removed" in str(e.value)
    assert "1 name is given both as a file and as a folder: x" in str(e.value)
    assert dumps(scan(dest)) == before
