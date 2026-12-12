"""reconcile with files whose C4 ID the description leaves null.

A null C4 ID names no content, so reconcile follows the Go reference's
measured outcome (release/1.0.27): an existing file is left entirely as it
is (its bytes, mode and time), and a missing one is not created. The paths
are named in one UserWarning (the count and the first few paths), the
existing `ReconcileResult.skipped` counts them, and `updated` counts only
files actually changed.

Through 1.0.26 c4py counted every existing null-ID file as updated while
changing nothing, created a missing one EMPTY (0 bytes, the run's time) for
an entry that states its size, and named none of them.

Whether a stated mode and time should apply to an existing null-ID file is
a separate, open question for every implementation; the Go reference does
not apply them today, and neither does this.

Real runs in temporary folders. A null-ID description is a scan made
without computing IDs (as `c4 id -m m` makes one).
"""

from __future__ import annotations

import os
import shutil
import warnings
from pathlib import Path

import pytest

from c4py import scan
from c4py.reconcile import ReconcilePlan, ReconcileResult, reconcile
from c4py.store import FSStore

T = 1767323040  # 2026-01-02T03:04:00Z
FILES = {
    "top.txt": b"top\n",
    "seq/f.0001.exr": b"frame 1\n",
    "seq/f.0002.exr": b"frame 2\n",
    "sub/x.txt": b"x\n",
}


def _tree(root: Path, files: dict[str, bytes] = FILES) -> Path:
    for name, data in files.items():
        p = root / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        p.chmod(0o644)
    for p in sorted(root.rglob("*"), reverse=True):
        os.utime(p, (T, T))
    os.utime(root, (T, T))
    return root


def _state(root: Path) -> dict[str, tuple[bytes, int, int]]:
    return {
        str(p.relative_to(root)): (p.read_bytes(), p.stat().st_mode & 0o777, int(p.stat().st_mtime))
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _setup(tmp_path: Path, files: dict[str, bytes] = FILES):
    described = _tree(tmp_path / "described", files)
    manifest = scan(described, compute_ids=False)
    work = tmp_path / "work"
    shutil.copytree(described, work)
    for p in sorted(work.rglob("*"), reverse=True):
        os.utime(p, (T, T))
    store = FSStore(tmp_path / "store")
    return manifest, work, store


def _expected(work: Path, paths: list[str]) -> str:
    """The warning, worded exactly as the Go reference's narration."""
    if len(paths) == 1:
        return f"skipped: {work}/: 1 entry with a null C4 ID, left as it is: {paths[0]}"
    tail = f", and {len(paths) - 5} more" if len(paths) > 5 else ""
    return (
        f"skipped: {work}/: {len(paths)} entries with a null C4 ID, left as they are: "
        + ", ".join(paths[:5])
        + tail
    )


def _skipped_warning(record, work: Path, paths: list[str]) -> None:
    """Exactly one warning from reconcile, naming the count and the paths."""
    msgs = [str(w.message) for w in record if issubclass(w.category, UserWarning)]
    assert len(msgs) == 1, msgs
    assert msgs[0] == _expected(work, paths)


def test_the_folder_as_described_changes_nothing_and_counts_nothing(tmp_path):
    manifest, work, store = _setup(tmp_path)
    before = _state(work)
    with pytest.warns(UserWarning) as record:
        result = reconcile(manifest, work, store=store)
    assert isinstance(result, ReconcileResult)
    assert _state(work) == before
    assert (result.created, result.updated, result.removed) == (0, 0, 0)
    assert result.skipped == len(FILES)
    _skipped_warning(record, work, sorted(FILES))


def test_an_existing_file_is_left_entirely_alone(tmp_path):
    manifest, work, store = _setup(tmp_path)
    top = work / "top.txt"
    top.chmod(0o600)
    os.utime(top, (1800000000, 1800000000))
    before = _state(work)
    with pytest.warns(UserWarning) as record:
        result = reconcile(manifest, work, store=store)
    assert _state(work) == before  # bytes, mode 0600 and the other time kept
    assert result.updated == 0
    _skipped_warning(record, work, sorted(FILES))


def test_a_missing_file_is_not_created(tmp_path):
    manifest, work, store = _setup(tmp_path)
    (work / "top.txt").unlink()
    before = _state(work)
    with pytest.warns(UserWarning) as record:
        result = reconcile(manifest, work, store=store)
    assert not (work / "top.txt").exists()
    assert _state(work) == before
    assert result.created == 0
    assert result.errors == []
    _skipped_warning(record, work, sorted(FILES))


def test_the_dry_run_warns_and_plans_nothing_for_them(tmp_path):
    manifest, work, store = _setup(tmp_path)
    (work / "top.txt").unlink()
    with pytest.warns(UserWarning) as record:
        plan = reconcile(manifest, work, store=store, dry_run=True)
    assert isinstance(plan, ReconcilePlan)
    assert [op for op in plan.operations if op.path in FILES] == []
    _skipped_warning(record, work, sorted(FILES))


def test_updated_counts_only_what_changed(tmp_path):
    # One file with a C4 ID (new content, in the store) among null-ID files.
    manifest, work, store = _setup(tmp_path)
    changed = tmp_path / "changed"
    _tree(changed)
    (changed / "sub/x.txt").write_bytes(b"x, changed\n")
    os.utime(changed / "sub/x.txt", (T, T))
    full = scan(changed, store=store)
    by_name = {e.name: e for e in full.entries}
    for e in manifest.entries:
        if e.name == "x.txt":
            e.c4id = by_name["x.txt"].c4id
            e.size = by_name["x.txt"].size
    with pytest.warns(UserWarning) as record:
        result = reconcile(manifest, work, store=store)
    assert (work / "sub/x.txt").read_bytes() == b"x, changed\n"
    assert result.updated == 1
    assert result.skipped == len(FILES) - 1
    _skipped_warning(record, work, sorted(set(FILES) - {"sub/x.txt"}))


def test_the_warning_shows_the_first_five_paths_and_how_many_more(tmp_path):
    files = {f"f{i}.txt": b"%d\n" % i for i in range(7)}
    manifest, work, store = _setup(tmp_path, files)
    with pytest.warns(UserWarning) as record:
        result = reconcile(manifest, work, store=store)
    assert result.skipped == 7
    msgs = [str(w.message) for w in record if issubclass(w.category, UserWarning)]
    assert msgs == [
        f"skipped: {work}/: 7 entries with a null C4 ID, left as they are: "
        "f0.txt, f1.txt, f2.txt, f3.txt, f4.txt, and 2 more"
    ]


def test_one_entry_is_named_in_the_singular(tmp_path):
    manifest, work, store = _setup(tmp_path, {"only.txt": b"only\n"})
    with pytest.warns(UserWarning) as record:
        result = reconcile(manifest, work, store=store)
    assert result.skipped == 1
    msgs = [str(w.message) for w in record if issubclass(w.category, UserWarning)]
    assert msgs == [f"skipped: {work}/: 1 entry with a null C4 ID, left as it is: only.txt"]


def test_five_or_fewer_entries_have_no_tail(tmp_path):
    manifest, work, store = _setup(tmp_path)
    with pytest.warns(UserWarning) as record:
        reconcile(manifest, work, store=store)
    msgs = [str(w.message) for w in record if issubclass(w.category, UserWarning)]
    assert msgs == [
        f"skipped: {work}/: 4 entries with a null C4 ID, left as they are: "
        "seq/f.0001.exr, seq/f.0002.exr, sub/x.txt, top.txt"
    ]


def test_no_null_ids_no_warning(tmp_path):
    described = _tree(tmp_path / "described")
    store = FSStore(tmp_path / "store")
    manifest = scan(described, store=store)
    work = tmp_path / "work"
    shutil.copytree(described, work)
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        result = reconcile(manifest, work, store=store)
    assert [w for w in record if issubclass(w.category, UserWarning)] == []
    assert result.skipped == 0


# HELD: the paths in the result as well as the warning. A new public name
# on a patch line waits for the maintainer.
def test_the_result_and_the_plan_name_the_skipped_paths(tmp_path):
    manifest, work, store = _setup(tmp_path)
    (work / "top.txt").unlink()
    with pytest.warns(UserWarning):
        plan = reconcile(manifest, work, store=store, dry_run=True)
    assert plan.skipped == sorted(FILES)
    with pytest.warns(UserWarning):
        result = reconcile(manifest, work, store=store)
    assert result.skipped_paths == sorted(FILES)
    assert result.skipped == len(result.skipped_paths)
