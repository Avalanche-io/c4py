"""A patch's folder lines state what the folder holds, or it is refused.

tests/vectors/changed-folder-vector is copied byte-identical from c4 core's
c4m/testdata/changed-folder-vector: one tree and a patch to it, written right
and written with one folder line that isn't the folder it lists. Each case
holds the chain and either what it resolves to (resolved.c4m) or the path the
refusal must name (refused.txt).

Through 1.0.28 such a patch was applied, and the wrong line kept.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from itertools import combinations
from pathlib import Path

import pytest

from c4py import apply_patch, dumps, loads, patch_diff
from c4py.entry import Entry
from c4py.id import identify_bytes
from c4py.manifest import Manifest, _derive_dirs

VECTOR = Path(__file__).parent / "vectors" / "changed-folder-vector"
CASES = sorted(d.name for d in VECTOR.iterdir() if d.is_dir())
FILES = ("a.txt", "d/a.txt", "d/b.txt", "d/x/a.txt", "e/x/a.txt")


def test_has_every_case():
    assert CASES == [
        "added-wrong-id", "added-wrong-size", "null-size", "right",
        "wrong-id", "wrong-id-below", "wrong-size",
    ]


@pytest.mark.parametrize("case", CASES)
def test_changed_folder_vector(case):
    chain = (VECTOR / case / "chain.c4m").read_text()
    refused = VECTOR / case / "refused.txt"
    if refused.exists():
        folder = refused.read_text().strip()
        with pytest.raises(ValueError, match=f"^the folder {folder} states size "):
            loads(chain)
        return
    assert dumps(loads(chain)) == (VECTOR / case / "resolved.c4m").read_text()


def _tree(files: tuple[str, ...], minute: int, content: str = "") -> Manifest:
    """A tree holding files, and always the folder d/. Folders have the time
    minute; every size and C4 ID is derived by the library."""
    when = datetime(2021, 3, 4, 11, minute, tzinfo=timezone.utc)
    paths = {"d/"} | set(files)
    for f in files:
        parts = f.split("/")[:-1]
        paths |= {"/".join(parts[:i]) + "/" for i in range(1, len(parts) + 1)}
    m = Manifest()
    for p in sorted(paths):
        name = p.rstrip("/").split("/")[-1]
        depth = p.rstrip("/").count("/")
        if p.endswith("/"):
            m.entries.append(
                Entry(name=name + "/", mode=0o40755, size=-1, timestamp=when, depth=depth)
            )
        else:
            data = (p + content).encode()
            m.entries.append(Entry(
                name=name, mode=0o644, size=len(data), depth=depth, c4id=identify_bytes(data),
                timestamp=datetime(2021, 1, 1, tzinfo=timezone.utc),
            ))
    m.sort_entries()
    _derive_dirs(
        m.entries, [(i, None) for i, e in enumerate(m.entries) if e.is_dir()], lambda i: when
    )
    return m


def _patch() -> tuple[Manifest, Manifest, Entry]:
    """A tree, a patch adding a file in d/x/, and the patch's line for d/."""
    old = _tree(("d/a.txt",), 6)
    patch = loads(patch_diff(old, _tree(("d/a.txt", "d/x/a.txt"), 7)))
    return old, patch, next(e for e in patch.entries if e.name == "d/")


@pytest.mark.parametrize("form", ["patch", "entries"])
@pytest.mark.parametrize("field", ["size", "c4id"])
def test_apply_patch_refuses_a_wrong_line_and_names_both_values(field, form):
    old, patch, d = _patch()
    size, c4id = d.size, d.c4id
    if field == "size":
        d.size += 1
    else:
        d.c4id = identify_bytes(b"another folder")
    before = dumps(old)
    with pytest.raises(ValueError) as exc:
        apply_patch(old, patch if form == "patch" else patch.entries)
    assert str(exc.value).startswith(
        f"the folder d/ states size {d.size} and C4 ID {d.c4id}; "
        f"what it holds after the patch gives size {size} and C4 ID {c4id}: "
    )
    assert dumps(old) == before


@pytest.mark.parametrize("folder", ["d/", "d/x/"])
@pytest.mark.parametrize("data", [b"another folder", b""])
def test_another_c4_id_with_nothing_listed_under_it_is_refused(folder, data):
    """The base lists the folder's children, and the patch gives the folder
    another C4 ID, the empty listing's included, and lists nothing. Through
    1.0.28 the old children were kept under the new C4 ID."""
    old = _tree(("d/a.txt", "d/x/a.txt"), 6)
    names = [n + "/" for n in folder.rstrip("/").split("/")]
    lines = [deepcopy(next(e for e in old.entries if e.name == n)) for n in names]
    was, lines[-1].c4id = lines[-1].c4id, identify_bytes(data)
    chain = f"{dumps(old)}{old.compute_c4id()}\n{dumps(Manifest(entries=lines))}"
    for run in (lambda: apply_patch(old, lines), lambda: loads(chain)):
        with pytest.raises(ValueError, match=f"^the folder {folder} is restated by") as exc:
            run()
        assert str(lines[-1].c4id) in str(exc.value) and str(was) in str(exc.value)
    # A null C4 ID names no other folder: the line changes, the children stay.
    lines[-1].c4id = None
    assert len(apply_patch(old, lines)) == len(old)


def test_a_null_size_or_c4_id_is_not_checked_and_is_kept():
    old, patch, d = _patch()
    d.size = -1
    assert next(e for e in apply_patch(old, patch).entries if e.name == "d/").size == -1
    old, patch, d = _patch()
    d.size, d.c4id = d.size + 1, None
    got = next(e for e in apply_patch(old, patch).entries if e.name == "d/")
    assert (got.size, got.c4id) == (d.size, None)


def test_every_patch_patch_diff_writes_passes():
    """Every pair of trees holding any of five files, with the folders'
    times changed or not, and one file's content changed."""
    sets = [c for n in range(len(FILES) + 1) for c in combinations(FILES, n)]
    ran = 0
    for a in sets:
        old = _tree(a, 6)
        for b in sets:
            for minute, content in ((6, ""), (7, ""), (6, "changed")):
                new = _tree(b, minute, content)
                text = patch_diff(old, new)
                got = apply_patch(old, loads(text)) if text else old
                assert dumps(got) == dumps(new), text
                ran += 1
    assert ran == 32 * 32 * 3
