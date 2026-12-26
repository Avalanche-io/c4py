"""patch_diff writes the line of a folder that has a change under it.

A folder with no C4 ID can have the same line on both sides while something
in it changed (a metadata scan states no C4 IDs). The patch restates that
line, then what changed under it. Through 1.0.28 patch_diff left the line
out, so the change was written under whichever folder came before it and
applied there, silently, or under none.

The shared changeset vector pins the text of one such patch
(test_changeset_vector.py); here every pair of small trees is tried.
"""

from __future__ import annotations

from datetime import datetime, timezone
from itertools import combinations

import pytest

from c4py import apply_patch, dumps, loads, patch_diff
from c4py.entry import Entry
from c4py.id import identify_bytes
from c4py.manifest import Manifest, _derive_dirs

WHEN = datetime(2021, 3, 4, 11, 6, tzinfo=timezone.utc)
FILES = ("a.txt", "c/a.txt", "d/a.txt", "d/x/a.txt", "d/x/b.txt")


def test_an_entry_with_no_folder_above_it_is_refused_by_name():
    """The shape patch_diff wrote when no folder came before the change."""
    old = _tree(("d/a.txt",), "null", "")
    changed = _tree(("d/a.txt",), "null", "2").entries[1:]
    text = dumps(Manifest(entries=changed))
    chain = f"{dumps(old)}{old.compute_c4id()}\n{text}"
    for run in (
        lambda: apply_patch(old, changed),
        lambda: apply_patch(old, loads(f"{old.compute_c4id()}\n{text}")),
        lambda: apply_patch(Manifest(entries=changed), old),
        lambda: loads(chain),
    ):
        with pytest.raises(ValueError, match="'a.txt' at depth 1 has no parent directory"):
            run()


def _tree(files: tuple[str, ...], folders: str, content: str) -> Manifest:
    """A tree holding files. Its folders state, all with one time: no C4 ID
    and no size ("null"); no C4 ID and one size ("sized"); what they hold
    ("stated"); or that, but no C4 ID for the folders inside others
    ("inner") or for the outermost ("outer")."""
    paths = set(files)
    for f in files:
        parts = f.split("/")[:-1]
        paths |= {"/".join(parts[:i]) + "/" for i in range(1, len(parts) + 1)}
    m = Manifest()
    for p in sorted(paths):
        name = p.rstrip("/").split("/")[-1] + ("/" if p.endswith("/") else "")
        data = (p + content).encode()
        m.entries.append(Entry(
            name=name, depth=p.rstrip("/").count("/"), timestamp=WHEN,
            mode=0o40755 if p.endswith("/") else 0o644,
            size=-1 if p.endswith("/") else len(data),
            c4id=None if p.endswith("/") else identify_bytes(data),
        ))
    m.sort_entries()
    dirs = [i for i, e in enumerate(m.entries) if e.is_dir()]
    if folders == "null":
        return m
    if folders == "sized":
        for i in dirs:
            m.entries[i].size = 40
        return m
    _derive_dirs(m.entries, [(i, None) for i in dirs], lambda i: WHEN)
    if folders == "stated":
        return m
    for i in dirs:
        if (m.entries[i].depth > 0) == (folders == "inner"):
            m.entries[i].c4id = None
    if folders == "inner":  # the outermost state the lines now under them
        top = [(i, None) for i in dirs if m.entries[i].depth == 0]
        _derive_dirs(m.entries, top, lambda i: WHEN)
    return m


@pytest.mark.parametrize("old_folders,new_folders", [
    ("null", "null"), ("sized", "sized"), ("inner", "inner"), ("outer", "outer"),
    ("null", "stated"), ("stated", "null"),
])
def test_every_pair_of_trees_with_folders_of_no_c4_id(old_folders, new_folders):
    """Every pair of trees holding any of five files, at three levels, with
    one content or two: the patch applies to the new tree, by itself and
    after the old tree's text, and every line in it has its folder's line."""
    sets = [c for n in range(len(FILES) + 1) for c in combinations(FILES, n)]
    news = [_tree(b, new_folders, content) for b in sets for content in ("", "2")]
    for a in sets:
        old = _tree(a, old_folders, "")
        for new in news:
            text = patch_diff(old, new)
            if not text:
                assert dumps(old) == dumps(new)
                continue
            patch = loads(text)
            depth = -1
            for e in patch.entries:
                assert e.depth <= depth + 1, text
                depth = e.depth if e.is_dir() else e.depth - 1
            assert dumps(apply_patch(old, patch)) == dumps(new), text
            if old.entries:
                assert dumps(loads(dumps(old) + text)) == dumps(new), text
