"""reconcile never loses a file's only copy unless the caller says so.

A file's bytes are lost when reconcile removes the file, or writes other
bytes over it, and its C4 ID is among none of the target's files; a file
that can't be read has no C4 ID to check, so its bytes count as lost too. A
swap, a renumber, a rotation or a rename loses nothing: the bytes are still
in the folder afterwards, under another name.

- With a ``store``, every lost file's bytes are put in it and read back
  before the first change; if that fails, reconcile raises having changed
  nothing.
- With no store, reconcile raises before any change, naming the files,
  unless the caller passes ``without_keeping=True``, which goes on and keeps
  nothing.

Through 1.0.27 reconcile removed and overwrote files and kept nothing, even
in the store it was given. Real runs in temporary folders; every target is a
scan of a real folder.
"""

from __future__ import annotations

import io
import os
from pathlib import Path

import pytest

from c4py import Workspace, identify_bytes, scan
from c4py.manifest import Manifest
from c4py.reconcile import reconcile
from c4py.store import FSStore, Store


@pytest.fixture(autouse=True)
def _no_configured_store(monkeypatch, tmp_path):
    """No store is configured: none in the environment, none in a config."""
    monkeypatch.delenv("C4_STORE", raising=False)
    monkeypatch.setattr("c4py.store.CONFIG_FILE", tmp_path / "no-config")


def _tree(folder: Path, files: dict[str, bytes]) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        (folder / name).write_bytes(data)
    return folder


def _snapshot(folder: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(folder)): p.read_bytes()
        for p in sorted(folder.rglob("*"))
        if p.is_file() and not p.name.startswith(".c4-workspace")
    }


def _target(tmp_path: Path, files: dict[str, bytes], store: Store | None = None) -> Manifest:
    return scan(_tree(tmp_path / "target", files), store=store)


# The destination of the removal-and-overwrite runs: a holds the target's
# bytes, b old bytes the target replaces, extra bytes the target doesn't name.
D = {"a": b"same\n", "b": b"old-b\n", "extra": b"mine-only\n"}
T = {"a": b"same\n", "b": b"new-b\n"}


# --- no store: refused, nothing changed -------------------------------------


def test_removal_with_no_store_is_refused(tmp_path):
    target = _target(tmp_path, {"a": b"same\n"})
    folder = _tree(tmp_path / "work", {"a": b"same\n", "extra": b"mine-only\n"})
    before = _snapshot(folder)
    with pytest.raises(ValueError) as exc:
        reconcile(target, folder)
    assert str(exc.value) == (
        "the bytes of 1 file would be lost (extra): removed or written over, with no "
        "copy left in the result, and no store is given to keep it; nothing was "
        "changed. Pass a store to keep it, or without_keeping=True to go on without "
        "keeping it"
    )
    assert _snapshot(folder) == before


def test_overwrite_with_no_store_is_refused(tmp_path):
    # The new bytes of b are in the folder already (n), so nothing is missing:
    # only old-b's loss stops the run.
    target = _target(tmp_path, {"b": b"new-b\n", "n": b"new-b\n"})
    folder = _tree(tmp_path / "work", {"b": b"old-b\n", "n": b"new-b\n"})
    before = _snapshot(folder)
    with pytest.raises(ValueError) as exc:
        reconcile(target, folder)
    assert str(exc.value).startswith("the bytes of 1 file would be lost (b): ")
    assert _snapshot(folder) == before


def test_dry_run_with_no_store_is_refused_too(tmp_path):
    target = _target(tmp_path, {"a": b"same\n"})
    folder = _tree(tmp_path / "work", {"a": b"same\n", "extra": b"mine-only\n"})
    with pytest.raises(ValueError):
        reconcile(target, folder, dry_run=True)


def test_refusal_names_the_first_few_then_a_count(tmp_path):
    target = _target(tmp_path, {"a": b"same\n"})
    extras = {f"x{i}": f"only {i}\n".encode() for i in range(7)}
    folder = _tree(tmp_path / "work", {"a": b"same\n", **extras})
    with pytest.raises(ValueError) as exc:
        reconcile(target, folder)
    text = str(exc.value)
    assert text.startswith("the bytes of 7 files would be lost (")
    assert "and 2 more): removed or written over" in text
    assert "no store is given to keep them; nothing was changed." in text
    assert sum(name in text for name in extras) == 5


@pytest.mark.skipif(os.name != "posix" or os.geteuid() == 0, reason="needs an unreadable file")
@pytest.mark.parametrize("with_store", [False, True])
def test_an_unreadable_file_that_would_be_removed_is_refused(tmp_path, with_store):
    target = _target(tmp_path, {"a": b"same\n"})
    folder = _tree(tmp_path / "work", {"a": b"same\n", "secret": b"unread\n"})
    (folder / "secret").chmod(0)
    try:
        store = FSStore(tmp_path / "store") if with_store else None
        with pytest.raises(ValueError) as exc:
            reconcile(target, folder, store=store)
        assert "secret" in str(exc.value)
        assert (folder / "secret").exists() and (folder / "a").exists()
    finally:
        if (folder / "secret").exists():
            (folder / "secret").chmod(0o644)
    assert (folder / "secret").read_bytes() == b"unread\n"


# --- a store: kept and read back first, then applied ------------------------


def test_with_a_store_lost_bytes_are_kept_then_applied(tmp_path):
    store = FSStore(tmp_path / "store")
    target = _target(tmp_path, T, store=store)
    folder = _tree(tmp_path / "work", D)
    reconcile(target, folder, store=store)
    assert _snapshot(folder) == T
    assert store.has(identify_bytes(b"old-b\n"))
    assert store.has(identify_bytes(b"mine-only\n"))


def test_workspace_checkout_keeps_lost_bytes_in_its_store(tmp_path):
    store = FSStore(tmp_path / "store")
    target = _target(tmp_path, T, store=store)
    folder = _tree(tmp_path / "work", D)
    Workspace(folder, store=store).checkout(target)
    assert _snapshot(folder) == T
    assert store.has(identify_bytes(b"old-b\n"))
    assert store.has(identify_bytes(b"mine-only\n"))


class _Watching(FSStore):
    """A store that records what the folder had at each put."""

    def __init__(self, root: Path, folder: Path) -> None:
        super().__init__(root)
        self.folder = folder
        self.seen: list[dict[str, bytes]] = []

    def put(self, source):  # type: ignore[no-untyped-def]
        self.seen.append(_snapshot(self.folder))
        return super().put(source)


def test_bytes_are_kept_before_the_first_change(tmp_path):
    folder = tmp_path / "work"
    store = _Watching(tmp_path / "store", folder)
    target = _target(tmp_path, T, store=FSStore(tmp_path / "store"))
    _tree(folder, D)
    reconcile(target, folder, store=store)
    assert store.seen and all(seen == D for seen in store.seen)


class _Refusing(FSStore):
    def put(self, source):  # type: ignore[no-untyped-def]
        raise OSError("the store is full")


class _Forgetting(FSStore):
    """A store whose put claims success and keeps nothing."""

    def put(self, source):  # type: ignore[no-untyped-def]
        return identify_bytes(source.read())


class _Corrupting(FSStore):
    """A store whose put keeps other bytes under the right C4 ID."""

    def put(self, source):  # type: ignore[no-untyped-def]
        data = source.read()
        c4id = identify_bytes(data)
        path = self._resolve_path(c4id)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data + b"damaged")
        return c4id


@pytest.mark.parametrize("kind", [_Refusing, _Forgetting, _Corrupting])
def test_a_store_that_does_not_keep_them_stops_the_run(tmp_path, kind):
    content = FSStore(tmp_path / "content")
    target = _target(tmp_path, T, store=content)
    store = kind(tmp_path / "store")
    for data in T.values():  # the target's content, for the update
        FSStore.put(store, io.BytesIO(data))
    folder = _tree(tmp_path / "work", D)
    with pytest.raises(ValueError) as exc:
        reconcile(target, folder, store=store)
    assert "nothing was written or removed" in str(exc.value)
    assert _snapshot(folder) == D


# --- without_keeping=True: goes on, keeps nothing ----------------------------


def test_without_keeping_proceeds_with_no_store(tmp_path):
    target = _target(tmp_path, {"a": b"same\n"})
    folder = _tree(tmp_path / "work", {"a": b"same\n", "extra": b"mine-only\n"})
    reconcile(target, folder, without_keeping=True)
    assert _snapshot(folder) == {"a": b"same\n"}


def test_without_keeping_keeps_nothing_in_a_store(tmp_path):
    content = FSStore(tmp_path / "content")
    target = _target(tmp_path, T, store=content)
    folder = _tree(tmp_path / "work", D)
    reconcile(target, folder, store=content, without_keeping=True)
    assert _snapshot(folder) == T
    assert not content.has(identify_bytes(b"mine-only\n"))
    assert not content.has(identify_bytes(b"old-b\n"))


def test_workspace_checkout_without_keeping(tmp_path):
    content = FSStore(tmp_path / "content")
    target = _target(tmp_path, T, store=content)
    folder = _tree(tmp_path / "work", D)
    Workspace(folder, store=content).checkout(target, without_keeping=True)
    assert _snapshot(folder) == T
    assert not content.has(identify_bytes(b"mine-only\n"))


# --- nothing lost: proceeds with or without a store --------------------------

SHAPES = {
    "swap": ({"a": b"1\n", "b": b"2\n"}, {"a": b"2\n", "b": b"1\n"}),
    "renumber": (
        {f"f.{i:04d}": f"frame {i}\n".encode() for i in range(1, 6)},
        {f"f.{i + 1:04d}": f"frame {i}\n".encode() for i in range(1, 6)},
    ),
    "rotation": (
        {"a": b"1\n", "b": b"2\n", "c": b"3\n"},
        {"a": b"3\n", "b": b"1\n", "c": b"2\n"},
    ),
    "rename": ({"old": b"x\n"}, {"new": b"x\n"}),
    "duplicate removed": ({"a": b"x\n", "dup": b"x\n"}, {"a": b"x\n"}),
}


@pytest.mark.parametrize("shape", sorted(SHAPES))
@pytest.mark.parametrize("with_store", [False, True])
def test_nothing_lost_proceeds(tmp_path, shape, with_store):
    start, end = SHAPES[shape]
    target = _target(tmp_path, end)
    folder = _tree(tmp_path / "work", start)
    store = FSStore(tmp_path / "store") if with_store else None
    result = reconcile(target, folder, store=store)
    assert not getattr(result, "errors", []), result
    assert _snapshot(folder) == end
    assert sorted(os.listdir(folder)) == sorted(end)  # nothing left behind


@pytest.mark.skipif(os.name != "posix", reason="needs a symbolic link")
def test_removing_a_link_loses_no_bytes(tmp_path):
    target = _target(tmp_path, {"a": b"same\n"})
    folder = _tree(tmp_path / "work", {"a": b"same\n"})
    (folder / "link").symlink_to("a")
    reconcile(target, folder)
    assert sorted(os.listdir(folder)) == ["a"]


@pytest.mark.skipif(os.name != "posix", reason="needs POSIX modes")
def test_an_overwrite_keeps_the_files_mode_where_the_target_states_none(tmp_path):
    # Writes replace a file rather than write into it (a staged link must
    # never change); a null mode still never overwrites the file's own.
    store = FSStore(tmp_path / "store")
    target = _target(tmp_path, T, store=store)
    for path, entry in target.flat_entries():
        if path == "b":
            entry.mode = 0  # null: no stated mode
    folder = _tree(tmp_path / "work", D)
    (folder / "b").chmod(0o600)
    reconcile(target, folder, store=store)
    assert (folder / "b").read_bytes() == b"new-b\n"
    assert (folder / "b").stat().st_mode & 0o777 == 0o600
