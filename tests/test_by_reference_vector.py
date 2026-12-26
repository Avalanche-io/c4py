"""merge held to the shared by-reference vector.

tests/vectors/by-reference-vector is copied byte-identical from c4 core's
c4m/testdata/by-reference-vector: a merge that meets a folder given as one
line, its C4 ID with nothing listed under it. Each case holds the inputs and
either the result, with the merge's time at 2026-01-05T12:00:00Z
(merged.c4m), or the folder the refusal must name (refused.txt).

Through 1.0.28 merge took such a folder for an empty one, and the files in it
were missing from the result with nothing said.
"""

from __future__ import annotations

import importlib
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path

import pytest

from c4py import loads
from c4py.diff import merge
from c4py.encoder import dumps
from c4py.manifest import Manifest

# c4py exports a function named diff, which shadows the module of that name.
diff_mod = importlib.import_module("c4py.diff")

VECTOR = Path(__file__).parent / "vectors" / "by-reference-vector"
CLOCK = datetime(2026, 1, 5, 12, 0, 0, tzinfo=timezone.utc)
CASES = sorted(d.name for d in VECTOR.iterdir() if d.is_dir())


@pytest.fixture(autouse=True)
def pinned_clock(monkeypatch):
    monkeypatch.setattr(diff_mod, "_merge_now", lambda: CLOCK)


def _read(case: str, name: str) -> Manifest | None:
    p = VECTOR / case / name
    return loads(p.read_text()) if p.exists() else None


def test_has_every_case():
    assert CASES == [
        "a-folder-down", "base-both-changed", "base-changed-side",
        "base-listed-local-same", "base-listed-remote-same",
        "base-local-unchanged", "base-local-unchanged-emptied",
        "base-remote-unchanged", "base-remote-unchanged-emptied",
        "base-removed", "base-removed-listed", "both", "emptied-by-both",
        "emptied-one-line-other", "local", "one-side-only", "remote",
        "same-both", "same-local", "same-remote",
    ]


@pytest.mark.parametrize("case", CASES)
def test_by_reference_vector(case):
    base, local, remote = (_read(case, n) for n in ("base.c4m", "local.c4m", "remote.c4m"))
    refused = VECTOR / case / "refused.txt"
    if refused.exists():
        folder = refused.read_text().strip()
        with pytest.raises(ValueError, match="merge can't look inside 1 folder") as exc:
            merge(base, local, remote)
        assert f"\n  {folder}: c4" in str(exc.value)
        return
    before = [dumps(m) for m in (base, local, remote) if m is not None]
    merged, conflicts = merge(base, local, remote)
    assert conflicts == []
    assert [dumps(m) for m in (base, local, remote) if m is not None] == before
    assert dumps(merged) == (VECTOR / case / "merged.c4m").read_text()


def test_a_folder_with_no_c4_id_is_not_refused():
    """A null C4 ID names no listing, so it is not a folder by reference."""
    local, remote = _read("remote", "local.c4m"), _read("remote", "remote.c4m")
    for e in remote.entries:
        e.c4id = None
    merged, conflicts = merge(None, local, remote)
    assert conflicts == []
    assert [p for p, _ in merged.flat_entries()] == [p for p, _ in local.flat_entries()]


def test_a_folder_unchanged_from_the_base_keeps_the_bases_time():
    """The base is asked last: its time is kept where the result is its
    folder by C4 ID and neither side's line states that C4 ID."""
    base = _read("same-remote", "local.c4m")  # d/ holding a and b
    local, remote = deepcopy(base), deepcopy(base)
    for side in (local, remote):  # neither side states its folder's C4 ID
        side.entries[0].c4id = None
        side.entries[0].timestamp = CLOCK
    merged, _ = merge(base, local, remote)
    assert dumps(merged) == dumps(base)


def test_a_null_time_is_kept_from_the_side_the_folder_is_unchanged_from():
    d = VECTOR.parent / "merge-vector" / "remote-holds-more"
    local, remote = (loads((d / n).read_text()) for n in ("local.c4m", "remote.c4m"))
    more = next(e for e in remote.entries if e.name == "more/")
    more.timestamp = datetime.fromtimestamp(0, timezone.utc)
    for a, b in ((local, remote), (remote, local)):
        merged, _ = merge(None, a, b)
        assert dumps(merged) == dumps(remote)
