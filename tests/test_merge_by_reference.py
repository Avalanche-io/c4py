"""merge and diff never answer for a folder they can't see into.

A folder line with a C4 ID and no children listed carries the folder by
reference. The first test here tries every way three inputs can hold one
folder, each listed or given as one line: merge refuses, or its result
describes what the merge of the listed inputs describes. It is the Go
reference's TestMergeRefusesOrAgreesWithTheListedInputs.

Trees are built through the c4m entries, every folder's size and C4 ID
derived by the library.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone

import pytest

from c4py import diff
from c4py.__main__ import main
from c4py.diff import merge
from c4py.encoder import dumps
from c4py.entry import Entry
from c4py.id import C4ID, identify_bytes
from c4py.manifest import _EMPTY_LISTING_ID, Manifest, _derive_dirs, _one_line_folders

WHEN = datetime(2021, 3, 4, 11, 6, 0, tzinfo=timezone.utc)


def _tree(files: str, *folders: str) -> Manifest:
    """The folders, one in another, the innermost holding a file for each
    letter of files."""
    entries = [
        Entry(name=f + "/", mode=0o40755, size=-1, timestamp=WHEN, depth=i)
        for i, f in enumerate(folders)
    ]
    entries += [
        Entry(name=f, mode=0o644, size=1, timestamp=WHEN, depth=len(folders),
              c4id=identify_bytes(f.encode()))
        for f in files
    ]
    _derive_dirs(entries, [(i, None) for i in range(len(folders))], lambda i: WHEN)
    return Manifest(entries=entries)


def _cut(m: Manifest, depth: int) -> Manifest:
    """m down to depth: the folders at it as their lines alone."""
    return Manifest(entries=[deepcopy(e) for e in m.entries if e.depth <= depth])


def test_merge_refuses_or_agrees_with_the_listed_inputs():
    contents: dict[C4ID, list[Entry]] = {}  # a folder's C4 ID -> what is under it

    def states(*folders: str) -> list[tuple[Manifest, bool]]:
        out = [(Manifest(), True)]
        for files in ("", "a", "b", "ab"):
            m = _tree(files, *folders)
            out.append((m, True))
            for i in range(len(folders)):
                contents[m.entries[i].c4id] = m.entries[i + 1:]
            for depth in range(len(folders)):
                one = _cut(m, depth)
                if len(one) < len(m):
                    out.append((one, False))
        return out

    def whole(m: Manifest) -> Manifest:
        # Every tree here has one shape, so a folder is always at one depth.
        refs = {id(e) for _, e in _one_line_folders(m)}
        out = Manifest()
        for e in m.entries:
            out.entries.append(deepcopy(e))
            if id(e) in refs:
                out.entries.extend(deepcopy(contents[e.c4id]))
        return out

    def describes(m: Manifest) -> list[tuple[str, str]]:
        return [(p, "" if e.is_dir() else str(e.c4id)) for p, e in whole(m).flat_entries()]

    ran = refused = 0
    for folders in (("d",), ("d", "x")):
        sides = states(*folders)
        for b, b_listed in [(None, True), *sides]:
            for loc, loc_listed in sides:
                for r, r_listed in sides:
                    want, want_conflicts = merge(
                        None if b is None else whole(b), whole(loc), whole(r)
                    )
                    ran += 1
                    try:
                        got, conflicts = merge(b, loc, r)
                    except ValueError as err:
                        assert "merge can't look inside" in str(err)
                        assert not (b_listed and loc_listed and r_listed), str(err)
                        refused += 1
                        continue
                    shown = "\n--\n".join("none" if m is None else dumps(m) for m in (b, loc, r))
                    assert describes(got) == describes(want), shown
                    assert len(conflicts) == len(want_conflicts), shown
    assert (ran, refused) == (2448, 1554)  # as the Go reference


def test_a_folder_the_merge_empties_is_empty():
    ab = _tree("ab", "d")
    for base, local, remote in (
        (ab, _tree("a", "d"), _tree("b", "d")),
        (_cut(ab, 0), _cut(ab, 0), _tree("", "d")),
        (_cut(ab, 0), _tree("", "d"), _cut(ab, 0)),
    ):
        merged, conflicts = merge(base, local, remote)
        assert conflicts == []
        assert [(e.name, e.size, str(e.c4id)) for e in merged.entries] == [
            ("d/", 0, _EMPTY_LISTING_ID)
        ]


def test_a_listing_is_checked_before_it_is_shared():
    ab = _tree("ab", "d")
    part = Manifest(entries=deepcopy(ab.entries[:2]))  # the C4 ID of a and b, listing a
    with pytest.raises(ValueError, match="\n  d/: c4"):
        merge(None, part, _cut(ab, 0))
    merged, _ = merge(None, _cut(ab, 0), ab)
    assert dumps(merged) == dumps(ab)
    # Where one input lists it in part, another's full listing answers.
    for base, local in ((ab, part), (part, ab)):
        merge(base, local, _cut(ab, 0))


def test_a_listing_with_an_unstated_folder_is_not_shared():
    """A listing that names a folder with a null C4 ID doesn't say what that
    folder holds, so the folder above it can't be taken as seen: refused
    where it matters, never a file lost."""
    m = _tree("a", "d", "x")
    d, x = m.entries[:2]
    x.c4id = None
    _derive_dirs(m.entries, [(0, None)], lambda i: WHEN)
    assert x.c4id is None and d.c4id == _cut(m, 0).entries[0].c4id
    for local, remote in ((_cut(m, 0), m), (m, _cut(m, 0))):
        with pytest.raises(ValueError, match="\n  d/: c4"):
            merge(m, local, remote)
        merged, conflicts = merge(None, local, remote)
        assert conflicts == []
        assert [p for p, _ in merged.flat_entries()] == ["d", "d/x", "d/x/a"]


@pytest.mark.parametrize("folders,depth,named", [(("d",), 0, "d/"), (("d", "x"), 1, "d/x/")])
def test_diff_refuses_two_c4_ids_it_cant_see_into(folders, depth, named):
    a, ab = _tree("a", *folders), _tree("ab", *folders)
    for old, new in ((_cut(a, depth), ab), (a, _cut(ab, depth)), (_cut(a, depth), _cut(ab, depth))):
        for pair in ((old, new), (new, old)):
            with pytest.raises(ValueError, match="diff can't look inside 1 folder") as exc:
                diff(*pair)
            assert f"\n  {named}: c4" in str(exc.value)


def test_diff_takes_one_c4_id_for_one_folder_in_either_form():
    ab = _tree("ab", "d", "x")
    for depth in (0, 1):
        one = _cut(ab, depth)
        for old, new in ((one, ab), (ab, one), (one, one)):
            assert diff(old, new).is_empty
    # Held by one side only, it is added or removed by its line.
    one = _cut(ab, 0)
    assert [e.name for e in diff(Manifest(), one).added] == ["d/"]
    assert [e.name for e in diff(one, Manifest()).removed] == ["d/"]
    # What follows the folder is still compared.
    after = _tree("z", "e")
    old = Manifest(entries=[*_cut(ab, 0).entries, *_tree("", "e").entries])
    new = Manifest(entries=[*ab.entries, *after.entries])
    assert [e.name for e in diff(old, new).added] == ["z"]
    # An empty folder is listed in full as it is.
    assert [e.name for e in diff(_tree("", "d"), _tree("a", "d")).added] == ["a"]


def test_the_diff_command_reports_the_refusal(tmp_path, monkeypatch, capsys):
    for name, m in (("old", _cut(_tree("a", "d"), 0)), ("new", _tree("ab", "d"))):
        (tmp_path / name).write_text(dumps(m))
    monkeypatch.setattr("sys.argv", ["c4py", "diff", str(tmp_path / "old"), str(tmp_path / "new")])
    with pytest.raises(SystemExit) as exc:
        raise SystemExit(main())
    out = capsys.readouterr()
    assert exc.value.code == 1 and out.out == ""
    assert "error: diff can't look inside 1 folder" in out.err
