"""A changeset, as ``c4 diff`` writes it, and the chain ``c4 diff >>`` makes.

The shared changeset vector (c4 core ``c4m/testdata/changeset-vector/``,
c4 #175), vendored byte for byte. Its MUST
rules: every patch writer, given ``base.c4m`` and ``v2.c4m``, writes
``changeset.c4m`` byte for byte, and given ``v2.c4m`` and ``v3.c4m``,
writes ``changeset-v3.c4m``; every chain reader resolves ``chain.c4m`` to
``v2.c4m`` and ``chain-v3.c4m`` to ``v3.c4m``.

The v3 case removes a directory (``sub/deep/``) and the file in it. A
removed directory is its own line alone: a directory restated with children
under it is deepened, never removed. Through 1.0.26 ``patch_diff`` restated
the removed directory's file too, so its patch removed the file and kept the
directory, empty.

The meta case has folders with no C4 IDs, whose lines are the same in both
states while something under them changed: each line comes before what
changed under it. Through 1.0.28 ``patch_diff`` left them out, so ``sub/y``
was listed under ``aa/``, the folder before it, and applied there.

A patch section is canonical c4m text: "files before directories, then
natural sort within each group" (SPECIFICATION.md). Through 2026-11-16
c4py's ``patch_diff`` emitted its entries in sorted path order, so within
``sub/`` the directory ``deep/`` came before the files ``gone.txt`` and
``new.txt``. Core 1.0.27 and c4py both read that order back to the same
state, but the bytes, and so the changeset's C4 ID, were not core's.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from c4py.decoder import load, loads
from c4py.diff import apply_patch, patch_diff
from c4py.encoder import dumps

VECTOR = Path(__file__).parent / "vectors" / "changeset-vector"


def _text(name: str) -> str:
    return (VECTOR / name).read_bytes().decode("utf-8")


def test_patch_diff_writes_changeset_byte_for_byte() -> None:
    got = patch_diff(load(str(VECTOR / "base.c4m")), load(str(VECTOR / "v2.c4m")))
    assert got == _text("changeset.c4m")


def test_changeset_never_ends_with_a_bare_id() -> None:
    got = patch_diff(load(str(VECTOR / "base.c4m")), load(str(VECTOR / "v2.c4m")))
    last = got.rstrip("\n").split("\n")[-1]
    assert not (len(last) == 90 and last.startswith("c4"))


def test_patch_diff_of_an_unchanged_state_is_empty() -> None:
    """Nothing changed: nothing written, as ``c4 diff base.c4m base.c4m``.

    Through 1.0.26 (and on this line before this change) the result was
    the base ID alone, a bare C4 ID that ends the file it is appended to.
    """
    base = load(str(VECTOR / "base.c4m"))
    assert patch_diff(base, load(str(VECTOR / "base.c4m"))) == ""


def test_unchanged_patch_appended_to_base_reads_back_as_base() -> None:
    """``base.c4m + patch_diff(base, base)`` is a c4m every reader accepts.

    A lone ID appended made a file ending in a bare C4 ID, which c4py's own
    reader and core 1.0.27's (``c4 id``) refuse as an empty patch section.
    """
    base = load(str(VECTOR / "base.c4m"))
    text = _text("base.c4m") + patch_diff(base, load(str(VECTOR / "base.c4m")))
    last = text.rstrip("\n").split("\n")[-1]
    assert not (len(last) == 90 and last.startswith("c4"))
    assert dumps(loads(text)) == _text("base.c4m")


def test_chain_resolves_to_v2() -> None:
    m = load(str(VECTOR / "chain.c4m"))
    assert "sub/gone.txt" not in [p for p, _ in m.flat_entries()]
    assert dumps(m) == _text("v2.c4m")


def test_patch_diff_appended_to_base_resolves_to_v2() -> None:
    base, v2 = load(str(VECTOR / "base.c4m")), load(str(VECTOR / "v2.c4m"))
    assert dumps(loads(_text("base.c4m") + patch_diff(base, v2))) == _text("v2.c4m")


def test_apply_changeset_patch_to_base_is_v2() -> None:
    patch = loads(_text("changeset.c4m").split("\n", 1)[1])
    assert dumps(apply_patch(load(str(VECTOR / "base.c4m")), patch)) == _text("v2.c4m")


def test_patch_diff_writes_changeset_v3_byte_for_byte() -> None:
    """A removed directory is restated alone, with nothing under it."""
    got = patch_diff(load(str(VECTOR / "v2.c4m")), load(str(VECTOR / "v3.c4m")))
    assert got == _text("changeset-v3.c4m")


def test_chain_v3_resolves_to_v3() -> None:
    assert dumps(load(str(VECTOR / "chain-v3.c4m"))) == _text("v3.c4m")


def test_apply_changeset_v3_patch_to_v2_is_v3() -> None:
    patch = loads(_text("changeset-v3.c4m").split("\n", 1)[1])
    assert dumps(apply_patch(load(str(VECTOR / "v2.c4m")), patch)) == _text("v3.c4m")


def test_patch_diff_v3_appended_to_v2_removes_the_directory() -> None:
    """c4py's own patch, appended to v2, resolves to v3: the removed
    directory is gone, not left behind empty."""
    v2, v3 = load(str(VECTOR / "v2.c4m")), load(str(VECTOR / "v3.c4m"))
    resolved = loads(_text("v2.c4m") + patch_diff(v2, v3))
    assert "sub/deep/" not in [p for p, _ in resolved.flat_entries()]
    assert dumps(resolved) == _text("v3.c4m")


def test_patch_diff_writes_changeset_meta_byte_for_byte() -> None:
    """A folder's unchanged line comes before what changed under it."""
    got = patch_diff(load(str(VECTOR / "meta.c4m")), load(str(VECTOR / "meta-v2.c4m")))
    assert got == _text("changeset-meta.c4m")


def test_chain_meta_resolves_to_meta_v2() -> None:
    assert dumps(load(str(VECTOR / "chain-meta.c4m"))) == _text("meta-v2.c4m")


def test_apply_changeset_meta_patch_to_meta_is_meta_v2() -> None:
    patch = load(str(VECTOR / "changeset-meta.c4m"))
    assert dumps(apply_patch(load(str(VECTOR / "meta.c4m")), patch)) == _text("meta-v2.c4m")


# The README's round-trip table: each file, and what it re-encodes to.
ROUND_TRIP = [
    (name, name if to == "itself" else to.strip("`"))
    for name, to in re.findall(
        r"^\| `([^`]+)` +\| (itself|`[^`]+`) +\|$", _text("README.md"), re.MULTILINE
    )
]


def test_the_round_trip_table_names_every_file() -> None:
    assert sorted(n for n, _ in ROUND_TRIP) == sorted(p.name for p in VECTOR.glob("*.c4m"))


@pytest.mark.parametrize("name,to", ROUND_TRIP)
def test_round_trip(name: str, to: str) -> None:
    assert dumps(load(str(VECTOR / name))) == _text(to)


def test_a_removed_directory_hides_only_its_own_children(tmp_path) -> None:
    """Removing ``deep/`` folds only its own children into its line: a file
    removed from a sibling whose name starts the same (``deep2/x.txt``) is
    still written as its own removal."""
    import os

    import c4py

    def tree(root, files):
        for rel, body in files.items():
            p = root / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(body)
            os.utime(p, (1_700_000_000, 1_700_000_000))
        for d in sorted({p for p in root.rglob("*") if p.is_dir()}, key=lambda p: -len(str(p))):
            os.utime(d, (1_700_000_000, 1_700_000_000))
        os.utime(root, (1_700_000_000, 1_700_000_000))
        return c4py.scan(str(root))

    old = tree(tmp_path / "old", {"deep/leaf.txt": "leaf\n", "deep2/x.txt": "x\n", "deep2/y.txt": "y\n"})
    new = tree(tmp_path / "new", {"deep2/y.txt": "y\n"})
    resolved = loads(dumps(old) + patch_diff(old, new))
    assert dumps(resolved) == dumps(new)
