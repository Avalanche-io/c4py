"""A patch section is checked against the state it names.

A patch section opens with a bare C4 ID, its checkpoint: the C4 ID of the
state the sections before it resolve to, the state the patch was made for. A
section whose checkpoint names any other state is refused wherever a chain is
resolved (``load``, ``loads``, ``reconcile``, ``Workspace.checkout``), with a
``ValueError`` naming both C4 IDs, before anything is changed. There is no
override. Through 1.0.27 the checkpoint was read and never compared, so a
patch made for one state and put after another was applied to it, and
``reconcile`` made the folder that wrong state.

Every chain here is made with c4py's own API from real folders (``scan``,
``dumps``, ``patch_diff``), or is a byte-identical copy of the Go reference's
``c4m/testdata/legacy-checkpoint``.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from c4py import Workspace, dumps, load, loads, patch_diff, scan
from c4py.manifest import Manifest
from c4py.reconcile import reconcile
from c4py.store import FSStore

LEGACY = Path(__file__).parent / "vectors" / "legacy-checkpoint"


def _tree(folder: Path, files: dict[str, bytes]) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        (folder / name).write_bytes(data)
    return folder


def _snapshot(folder: Path) -> dict[str, bytes]:
    return {p.name: p.read_bytes() for p in sorted(folder.iterdir()) if p.is_file()}


def _states(tmp_path: Path, store: FSStore | None = None) -> dict[str, Manifest]:
    """Four states: a and b differ by one file; y holds a's file and one more,
    so a patch made for a means nothing after y; c is b with one more file."""
    trees = {
        "a": {"f": b"f\n"},
        "b": {"k": b"k\n"},
        "y": {"f": b"f\n", "j": b"j\n"},
        "c": {"k": b"k\n", "m": b"m\n"},
    }
    return {
        name: scan(_tree(tmp_path / "trees" / name, files), store=store)
        for name, files in trees.items()
    }


def _mismatch(err: BaseException, named: object, made: object) -> None:
    text = str(err)
    assert "patch ID does not match prior content" in text, text
    assert f"it names {named}" in text, text
    assert f"the sections before it make {made}" in text, text


def test_a_patch_put_after_another_state_is_refused(tmp_path):
    s = _states(tmp_path)
    bad = dumps(s["y"]) + patch_diff(s["a"], s["b"])
    with pytest.raises(ValueError) as exc:
        loads(bad)
    _mismatch(exc.value, s["a"].compute_c4id(), s["y"].compute_c4id())


def test_a_second_patch_made_for_another_state_is_refused(tmp_path):
    s = _states(tmp_path)
    # The first patch is right; the second was made for y, not for b.
    bad = dumps(s["a"]) + patch_diff(s["a"], s["b"]) + patch_diff(s["y"], s["c"])
    path = tmp_path / "bad.c4m"
    path.write_text(bad)
    for read in (lambda: loads(bad), lambda: load(str(path))):
        with pytest.raises(ValueError) as exc:
            read()
        _mismatch(exc.value, s["y"].compute_c4id(), s["b"].compute_c4id())


def test_a_correct_chain_resolves(tmp_path):
    s = _states(tmp_path)
    good = dumps(s["a"]) + patch_diff(s["a"], s["b"]) + patch_diff(s["b"], s["c"])
    assert loads(good).compute_c4id() == s["c"].compute_c4id()
    one = dumps(s["a"]) + patch_diff(s["a"], s["b"])
    assert loads(one).compute_c4id() == s["b"].compute_c4id()


def test_reconcile_of_a_mismatched_chain_leaves_the_folder_untouched(tmp_path):
    store = FSStore(tmp_path / "store")
    s = _states(tmp_path, store=store)
    path = tmp_path / "bad.c4m"
    path.write_text(dumps(s["a"]) + patch_diff(s["a"], s["b"]) + patch_diff(s["y"], s["c"]))
    folder = _tree(tmp_path / "work", {"f": b"f\n", "j": b"j\n"})
    before = _snapshot(folder)
    with pytest.raises(ValueError) as exc:
        reconcile(path, folder, store=store)
    _mismatch(exc.value, s["y"].compute_c4id(), s["b"].compute_c4id())
    assert _snapshot(folder) == before

    ws = Workspace(folder, store=store)
    with pytest.raises(ValueError):
        ws.checkout(str(path))
    assert _snapshot(folder) == before


def test_reconcile_of_a_correct_chain_applies_it(tmp_path):
    store = FSStore(tmp_path / "store")
    s = _states(tmp_path, store=store)
    path = tmp_path / "good.c4m"
    path.write_text(dumps(s["a"]) + patch_diff(s["a"], s["b"]) + patch_diff(s["b"], s["c"]))
    folder = _tree(tmp_path / "work", {"f": b"f\n"})
    reconcile(path, folder, store=store)
    assert _snapshot(folder) == {"k": b"k\n", "m": b"m\n"}


def test_legacy_checkpoint_written_by_1_0_26_is_refused():
    refused = (LEGACY / "refused-1.0.26-diffs.c4m").read_text()
    resolves = (LEGACY / "resolves-1.0.27.c4m").read_text()
    # The two files differ only in their checkpoints: the 1.0.26 one names
    # the first state by the ID 1.0.26 computed; the 1.0.27 one by the ID the
    # state has.
    named = refused.splitlines()[4]
    made = resolves.splitlines()[4]
    assert named != made and len(named) == len(made) == 90
    with pytest.raises(ValueError) as exc:
        loads(refused)
    _mismatch(exc.value, named, made)


def test_legacy_checkpoint_written_by_1_0_27_resolves():
    m = load(str(LEGACY / "resolves-1.0.27.c4m"))
    assert len(list(m.flat_entries())) == 6


def test_a_based_section_is_not_checked_against_an_unread_base():
    # A first-line bare C4 ID names an external base, which a plain decoder
    # doesn't have: the one section over it is read as before.
    vector = Path(__file__).parent / "vectors" / "chain-base-vector"
    m = loads((vector / "d1.c4m").read_text())
    assert m.base is not None
