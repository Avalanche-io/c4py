"""A fragment is never made to read as whole.

A c4m whose first line is a bare C4 ID is a fragment: a patch over a base
kept elsewhere. It describes no tree by itself, and c4py reads no store for
the base, so nothing public may turn a fragment into a Manifest that reads
as whole, or apply one to a state other than the one it names:

- ``dump``/``dumps`` write the base line first, so a fragment written out
  reads back as the same fragment;
- every public function that reads a Manifest as a tree refuses one
  whose base is set, naming the base: ``Manifest.filter``, ``merge``,
  ``patch_diff``, ``diff``, ``compute_c4id``, ``flat_entries`` and the
  counts and lookups built on it, ``resolve_chain``, ``log_chain``, and
  ``Workspace.diff_from_current``; ``validate`` says "fragment", never
  valid (``reconcile``, ``Workspace.checkout``, ``verify_tree`` and
  ``pool`` already refused);
- ``apply_patch(X, D)`` refuses a fragment ``X``, and a fragment ``D``
  unless ``X``'s C4 ID is the base ``D`` names (that is ``D`` made whole).

Through 1.0.28's gate (2900929) each of the first three dropped the base:
the result read as the section alone, and ``reconcile`` made a folder that
section, removing every file the base held and the patch didn't restate.

Every fragment here is made with c4py's own API from real folders.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from c4py import (
    Workspace,
    apply_patch,
    diff,
    dump,
    dumps,
    load,
    loads,
    log_chain,
    merge,
    patch_diff,
    reconcile,
    resolve_chain,
    scan,
    validate,
)
from c4py.manifest import Manifest
from c4py.store import FSStore

T = 1767344640  # 2026-01-02T09:04:00Z

A_FILES = {"one.txt": b"1", "two.txt": b"2", "sub/s.txt": b"s"}
B_FILES = {"one.txt": b"ONE", "two.txt": b"2", "sub/s.txt": b"s", "sub/new.txt": b"n"}


def _tree(folder: Path, files: dict[str, bytes]) -> Path:
    for rel, data in files.items():
        p = folder / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    for p in sorted(folder.rglob("*"), key=lambda q: -len(q.parts)):
        os.utime(p, (T, T))
    os.utime(folder, (T, T))
    return folder


def _contents(folder: Path) -> dict[str, bytes | None]:
    """The whole tree: every path, and every file's bytes."""
    out: dict[str, bytes | None] = {}
    for p in sorted(folder.rglob("*")):
        rel = p.relative_to(folder).as_posix()
        out[rel] = p.read_bytes() if p.is_file() else None
    return out


@pytest.fixture()
def world(tmp_path: Path) -> dict[str, object]:
    store = FSStore(tmp_path / "store")
    a = scan(_tree(tmp_path / "A", A_FILES), store=store)
    b = scan(_tree(tmp_path / "B", B_FILES), store=store)
    text = patch_diff(a, b)
    frag = loads(text)
    assert frag.base == a.compute_c4id()
    dest = _tree(tmp_path / "dest", A_FILES)
    return {"a": a, "b": b, "frag": frag, "text": text, "store": store,
            "dest": dest, "tmp": tmp_path}


def _names_base(err: BaseException, frag: Manifest, what: str = "") -> None:
    """The refusal names the base, says what to do, and, given *what*,
    names the function that refused (the guard at that entry point, not
    one deeper down)."""
    text = str(err)
    assert f"unresolved external base {frag.base}" in text, text
    assert "make it whole first" in text, text
    if what:
        assert f"{frag.base}: {what} can't use" in text, text


# ---------------------------------------------------------------------------
# dump / dumps: a fragment written out stays a fragment
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("pretty", [False, True])
def test_dumps_writes_the_base_line_first(world: dict, pretty: bool) -> None:
    frag = world["frag"]
    text = dumps(frag, pretty=pretty)
    assert text.splitlines()[0] == str(frag.base)
    again = loads(text)
    assert again.base == frag.base
    # A fragment's lines have no paths of their own (flat_entries refuses
    # it), so its lines are compared as lines.
    assert [e.format(2) for e in again.entries] == [e.format(2) for e in frag.entries]


def test_canonical_dumps_of_a_fragment_round_trips_byte_for_byte(world: dict) -> None:
    assert dumps(world["frag"]) == world["text"]


def test_dump_then_reconcile_is_refused_and_the_folder_unchanged(world: dict) -> None:
    path = world["tmp"] / "dumped.c4m"
    dump(world["frag"], str(path))
    before = _contents(world["dest"])
    again = load(str(path))
    assert again.base == world["frag"].base
    with pytest.raises(ValueError, match="unresolved external base"):
        reconcile(again, world["dest"], store=world["store"])
    assert _contents(world["dest"]) == before


def test_a_whole_manifest_dumps_with_no_base_line(world: dict) -> None:
    text = dumps(world["a"])
    assert loads(text).base is None
    assert not text.startswith("c4")


# ---------------------------------------------------------------------------
# filter, merge, patch_diff: refuse, naming the base
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("pattern", ["*", "*.txt"])
def test_filter_refuses_a_fragment(world: dict, pattern: str) -> None:
    with pytest.raises(ValueError) as exc:
        world["frag"].filter(pattern)
    _names_base(exc.value, world["frag"], "filter")


def test_filter_refuses_a_fragment_with_a_predicate(world: dict) -> None:
    with pytest.raises(ValueError) as exc:
        world["frag"].filter(lambda path, entry: True)
    _names_base(exc.value, world["frag"])


def test_filter_then_reconcile_never_materialises(world: dict) -> None:
    before = _contents(world["dest"])
    with pytest.raises(ValueError, match="unresolved external base"):
        reconcile(world["frag"].filter("*"), world["dest"], store=world["store"])
    assert _contents(world["dest"]) == before


@pytest.mark.parametrize("where", ["base", "local", "remote"])
def test_merge_refuses_a_fragment_in_any_place(world: dict, where: str) -> None:
    a, frag = world["a"], world["frag"]
    args = {"base": a, "local": a, "remote": a}
    args[where] = frag
    with pytest.raises(ValueError) as exc:
        merge(args["base"], args["local"], args["remote"])
    _names_base(exc.value, frag, "merge")


def test_merge_then_reconcile_never_materialises(world: dict) -> None:
    a = world["a"]
    before = _contents(world["dest"])
    with pytest.raises(ValueError, match="unresolved external base"):
        reconcile(merge(a, a, world["frag"])[0], world["dest"], store=world["store"])
    assert _contents(world["dest"]) == before


def test_merge_of_whole_manifests_still_works(world: dict) -> None:
    merged, conflicts = merge(world["a"], world["a"], world["b"])
    assert conflicts == []
    # A folder the merge changes takes the merge's time, so compare files.
    assert sorted((p, str(e.c4id)) for p, e in merged.files()) == sorted(
        (p, str(e.c4id)) for p, e in world["b"].files()
    )


@pytest.mark.parametrize("side", ["old", "new"])
def test_patch_diff_refuses_a_fragment_on_either_side(world: dict, side: str) -> None:
    a, b, frag = world["a"], world["b"], world["frag"]
    with pytest.raises(ValueError) as exc:
        if side == "old":
            patch_diff(frag, b)
        else:
            patch_diff(a, frag)
    _names_base(exc.value, frag, "patch_diff")


def test_patch_diff_chain_never_materialises_the_section(world: dict) -> None:
    """A.c4m plus patch_diff(A, fragment) read as one chain was the section
    alone, a whole tree; reconcile made the folder that."""
    a = world["a"]
    before = _contents(world["dest"])
    with pytest.raises(ValueError, match="unresolved external base"):
        chain = loads(dumps(a) + patch_diff(a, world["frag"]))
        reconcile(chain, world["dest"], store=world["store"])
    assert _contents(world["dest"]) == before


# ---------------------------------------------------------------------------
# apply_patch: only onto the state the fragment names
# ---------------------------------------------------------------------------


def test_apply_patch_onto_the_named_base_makes_it_whole(world: dict) -> None:
    result = apply_patch(world["a"], world["frag"])
    assert result.base is None
    assert result.compute_c4id() == world["b"].compute_c4id()


def test_apply_patch_onto_another_state_is_refused(world: dict) -> None:
    frag, b = world["frag"], world["b"]
    with pytest.raises(ValueError) as exc:
        apply_patch(b, frag)
    text = str(exc.value)
    # What is so: the base is named, and it is the wrong one, not unresolved.
    assert f"the patch names base {frag.base}; the state given is {b.compute_c4id()}" in text, text
    assert "unresolved" not in text, text


def test_apply_patch_onto_an_empty_manifest_is_refused(world: dict) -> None:
    with pytest.raises(ValueError, match=str(world["frag"].base)):
        apply_patch(Manifest(), world["frag"])


def test_apply_patch_onto_a_fragment_is_refused(world: dict) -> None:
    frag = world["frag"]
    with pytest.raises(ValueError) as exc:
        apply_patch(frag, world["a"])
    _names_base(exc.value, frag, "apply_patch")


def test_apply_patch_then_reconcile_onto_the_wrong_base_never_runs(world: dict) -> None:
    before = _contents(world["dest"])
    with pytest.raises(ValueError):
        reconcile(apply_patch(Manifest(), world["frag"]), world["dest"], store=world["store"])
    assert _contents(world["dest"]) == before


def test_apply_patch_onto_the_named_base_reconciles_to_b(world: dict) -> None:
    """The fragment made whole is applied: the folder becomes B, whole."""
    whole = apply_patch(world["a"], world["frag"])
    reconcile(whole, world["dest"], store=world["store"])
    assert _contents(world["dest"]) == _contents(world["tmp"] / "B")


# ---------------------------------------------------------------------------
# Every public reader of a Manifest as a tree refuses a fragment
# ---------------------------------------------------------------------------

# test name -> (the name the refusal gives, the call)
READERS = {
    "compute_c4id": ("compute_c4id", lambda m, w: m.compute_c4id()),
    "flat_entries": ("flat_entries", lambda m, w: m.flat_entries()),
    "files": ("files", lambda m, w: m.files()),
    "directories": ("directories", lambda m, w: m.directories()),
    "file_count": ("file_count", lambda m, w: m.file_count()),
    "dir_count": ("dir_count", lambda m, w: m.dir_count()),
    "total_size": ("total_size", lambda m, w: m.total_size()),
    "human_total": ("human_total", lambda m, w: m.human_total()),
    "summary": ("summary", lambda m, w: m.summary()),
    "duplicates": ("duplicates", lambda m, w: m.duplicates()),
    "path lookup": ("path lookup", lambda m, w: m["two.txt"]),
    "path lookup (in)": ("path lookup", lambda m, w: "two.txt" in m),
    "diff (old)": ("diff", lambda m, w: diff(m, w["b"])),
    "diff (new)": ("diff", lambda m, w: diff(w["a"], m)),
    "patch_diff (old)": ("patch_diff", lambda m, w: patch_diff(m, w["b"])),
    "patch_diff (new)": ("patch_diff", lambda m, w: patch_diff(w["a"], m)),
    "resolve_chain": ("resolve_chain", lambda m, w: resolve_chain(m)),
    "log_chain": ("log_chain", lambda m, w: log_chain(m)),
    "Workspace.diff_from_current": (
        "diff", lambda m, w: _workspace_on(m, w).diff_from_current()),
}


def _workspace_on(m: Manifest, w: dict) -> Workspace:
    ws = Workspace(w["dest"], store=w["store"])
    ws.current = m
    return ws


@pytest.mark.parametrize("name", sorted(READERS))
def test_every_tree_reader_refuses_a_fragment(world: dict, name: str) -> None:
    frag = world["frag"]
    what, call = READERS[name]
    with pytest.raises(ValueError) as exc:
        call(frag, world)
    _names_base(exc.value, frag, what)


@pytest.mark.parametrize("name", sorted(READERS))
def test_every_tree_reader_still_reads_a_whole_manifest(world: dict, name: str) -> None:
    READERS[name][1](world["b"], world)


def test_validate_says_fragment_never_valid(world: dict) -> None:
    frag = world["frag"]
    result = validate(frag)
    assert not result.is_valid
    assert any(
        i.message.startswith("fragment:") and str(frag.base) in i.message
        for i in result.errors
    ), result.issues
    assert validate(world["b"]).is_valid


def test_what_a_fragment_may_still_do(world: dict) -> None:
    """The decoder, the encoder, the base, copy, the raw lines and
    apply_patch onto the named state accept a fragment."""
    frag = world["frag"]
    assert frag.base is not None
    assert frag.copy().base == frag.base
    assert len(frag) == len(frag.entries) == 3
    assert [e.name for e in frag] == ["one.txt", "sub/", "new.txt"]
    assert loads(dumps(frag)).base == frag.base
