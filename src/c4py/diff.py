"""C4M diff, patch, and merge — compare, version, and combine manifests.

The c4m format supports patch chains: a base manifest followed by zero or more
patches, each starting with the C4 ID of the preceding state. This makes c4m
files self-describing version histories.

Operations:
- diff(a, b) -> DiffResult with added/removed/modified/same (high-level view)
- patch_diff(old, new) -> str (c4m patch text, suitable for appending)
- apply_patch(base, patch) -> Manifest (apply one patch to a base)
- resolve_chain(manifest) -> Manifest (resolve all patches to final state)
- log_chain(manifest) -> list[PatchInfo] (enumerate patches with stats)
- merge(base, local, remote) -> (Manifest, list[Conflict]) (three-way merge)

The CLI mapping:
- c4py.diff()          <-> c4 diff (high-level comparison)
- c4py.patch_diff()    <-> c4 diff old new (produces c4m patch)
- c4py.apply_patch()   <-> internal step of c4 patch
- c4py.resolve_chain() <-> c4 patch project.c4m
- c4py.log_chain()     <-> c4 log project.c4m
- c4py.merge()         <-> c4 merge path1 path2 [path3...]

Reference: github.com/Avalanche-io/c4/c4m/operations.go
           github.com/Avalanche-io/c4/c4m/merge.go
           github.com/Avalanche-io/c4/c4m/chain.go
"""

from __future__ import annotations

from collections.abc import Callable
from copy import copy, deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone

from .entry import NULL_SIZE, Entry, format_size
from .id import C4ID
from .manifest import (
    _EMPTY_LISTING_ID,
    Manifest,
    _by_reference,
    _cant_look_inside,
    _derive_dirs,
    _get_directory_children,
    _one_line_folders,
    _propagate_metadata,
    _refuse_fragment,
    range_data_for,
)


@dataclass
class DiffResult:
    """Result of comparing two manifests."""

    added: list[Entry] = field(default_factory=list)
    removed: list[Entry] = field(default_factory=list)
    modified: list[Entry] = field(default_factory=list)
    same: list[Entry] = field(default_factory=list)

    @property
    def is_empty(self) -> bool:
        """True if there are no differences."""
        return not self.added and not self.removed and not self.modified


@dataclass
class PatchInfo:
    """Summary of one patch in a chain."""

    index: int  # 1-based patch number
    c4id: C4ID | None  # C4 ID of the state after this patch
    added: int = 0
    removed: int = 0
    modified: int = 0
    is_base: bool = False  # True for the initial manifest (not a patch)
    entry_count: int = 0  # Total entries (only meaningful for base)


def _entry_paths(entries: list[Entry]) -> dict[str, Entry]:
    """Build a map from full path to entry by walking the entry list.

    Paths use forward slashes; directories end with '/'.
    Mirrors Go's EntryPaths in merge.go.
    """
    result: dict[str, Entry] = {}
    stack: list[str] = []

    for e in entries:
        while len(stack) > e.depth:
            stack.pop()

        full_path = "".join(stack) + e.name
        result[full_path] = e

        if e.is_dir():
            stack.append(e.name)

    return result


def _same_second(a: datetime, b: datetime) -> bool:
    """Two times are equal at the format's resolution: a c4m line carries
    whole seconds, so diff and patch compare to the second, as Go's c4m
    does (``entriesIdentical`` and ``entriesEqual`` in c4m/operations.go).
    Comparing the fraction put every unchanged entry of a scan into a
    patch whose line, once encoded, was byte-identical to the base's, and
    ``c4 patch`` read it as a removal (subsecond-vector, 2026-11-16)."""
    return a.replace(microsecond=0) == b.replace(microsecond=0)


def _entries_equal(a: Entry, b: Entry) -> bool:
    """Compare two entries for equality in diff context.

    If both have C4 IDs, compare by C4 ID and mode.
    Otherwise compare all attributes, timestamps to the second.
    """
    if a.name != b.name:
        return False

    if a.c4id is not None and b.c4id is not None:
        return a.c4id == b.c4id and a.mode == b.mode

    return (
        a.mode == b.mode
        and a.size == b.size
        and _same_second(a.timestamp, b.timestamp)
        and a.target == b.target
    )


def _entries_identical(a: Entry, b: Entry) -> bool:
    """Check if two entries are exactly the same across all metadata fields.

    Used by patch semantics: an exact duplicate signals removal.
    """
    return (
        a.name == b.name
        and a.mode == b.mode
        and _same_second(a.timestamp, b.timestamp)
        and a.size == b.size
        and a.c4id == b.c4id
        and a.target == b.target
        and a.hard_link == b.hard_link
        and a.flow_direction == b.flow_direction
        and a.flow_target == b.flow_target
    )


def diff(a: Manifest, b: Manifest) -> DiffResult:
    """Compare two manifests and categorize entries.

    Args:
        a: the "old" manifest
        b: the "new" manifest

    Returns:
        DiffResult with entries categorized as added, removed, modified, or same.
        Entries are matched by full path (name + depth position in tree).

    Raises:
        ValueError: either manifest is a fragment (its ``base`` is set),
            naming the base. A fragment is a patch over a base kept
            elsewhere, not a tree; apply it to the state it names first
            (``apply_patch``). Also raised, naming each, for a folder both
            have by different C4 IDs that either carries by reference (its
            line, no children listed): what it holds isn't here to compare.
            By one C4 ID it is the same folder, in whichever form, and
            nothing under it differs. Through 1.0.28 such a folder was taken
            for empty, and the files the other side lists there were
            reported as added or removed.
    """
    _refuse_fragment(a, "diff")
    _refuse_fragment(b, "diff")
    a_map = _entry_paths(a.entries)
    b_map = _entry_paths(b.entries)

    refs = {id(e) for m in (a, b) for _, e in _one_line_folders(m)}
    blind: dict[str, C4ID | None] = {}
    same: set[str] = set()
    for path, entry_a in a_map.items():
        other = b_map.get(path)
        if other is None or not entry_a.is_dir() or not other.is_dir():
            continue
        if id(entry_a) not in refs and id(other) not in refs:
            continue
        if entry_a.c4id == other.c4id:
            same.add(path)
        else:
            blind[path] = entry_a.c4id if id(entry_a) in refs else other.c4id
    if blind:
        raise _cant_look_inside("diff", blind)
    if same:
        a_map, b_map = _without_under(a_map, same), _without_under(b_map, same)

    result = DiffResult()

    # Check entries in A
    for path, entry_a in a_map.items():
        if path in b_map:
            entry_b = b_map[path]
            if _entries_equal(entry_a, entry_b):
                result.same.append(entry_a)
            else:
                result.modified.append(entry_b)
        else:
            result.removed.append(entry_a)

    # Check entries only in B (added)
    for path, entry_b in b_map.items():
        if path not in a_map:
            result.added.append(entry_b)

    return result


def _without_under(by_path: dict[str, Entry], folders: set[str]) -> dict[str, Entry]:
    """by_path, in tree order, without what lies under any of folders."""
    out: dict[str, Entry] = {}
    skip = ""
    for path, e in by_path.items():
        if skip and path.startswith(skip):
            continue
        skip = path if path in folders else ""
        out[path] = e
    return out


def _refuse_blind(old: Manifest, new: Manifest) -> None:
    """Refuse to write a patch that would have to look inside a folder
    carried by reference (a folder line with no children listed).

    patch_diff compares the children of a folder both sides hold, and c4py
    reads no store for listings, so a folder either side carries by
    reference would be compared as if it were empty. Through 1.0.27 it
    was: given A in one-level form (its subfolder by reference) and
    B whole, the patch restated the subfolder's unchanged file, which reads
    as its removal, and A plus that patch was neither A nor B; given A whole
    and its own one-level form, the patch between two descriptions of one
    tree removed a file. Refused, naming each folder, when both sides hold
    the folder and they are not the same line by reference (same C4 ID). A
    folder only one side holds is added or removed whole, by its line, and
    needs no look inside.
    """
    old_ref, new_ref = _by_reference(old), _by_reference(new)
    old_dirs = {p for p, e in old._flat_entries() if e.is_dir()}
    new_dirs = {p for p, e in new._flat_entries() if e.is_dir()}
    blind: dict[str, C4ID | None] = {}
    for path in sorted((set(old_ref) | set(new_ref)) & old_dirs & new_dirs):
        a, b = old_ref.get(path, False), new_ref.get(path, False)
        if a is not False and b is not False and a is not None and a == b:
            continue  # the same folder by reference on both sides
        blind[path] = old_ref[path] if path in old_ref else new_ref[path]
    if blind:
        raise _cant_look_inside("patch_diff", blind)


def patch_diff(old: Manifest, new: Manifest) -> str:
    """Produce a c4m patch from old to new.

    The output is valid c4m text. Its first line is a bare C4 ID — the identity
    of the old (base) state. The remaining lines are patch entries.

    Patch entry semantics (matched by name/path):
    - Entry only in new -> addition (entry emitted as-is)
    - Entry in both, any metadata differs -> modification (new entry emitted)
    - Entry in both, all fields identical -> removal (exact duplicate signals
      deletion). To remove a directory, restate it alone with no children: a
      directory restated identically with children under it is deepened, not
      removed (erratum 2026-07-31).
    - A directory whose own line is unchanged, with a change under it -> its
      line, unchanged, then the changes. A directory with no C4 ID can have
      one. Through 1.0.28 the line was left out, so what changed was written
      under whichever directory came before it, and applied there.

    This output can be appended to old.c4m to create a version chain:
        c4 diff before.c4m after.c4m >> before.c4m

    After the entries come the ID lists of the ranges the patch adds or
    changes, taken from ``new``, one per line sorted by C4 ID, as ``c4 diff``
    writes them; a removal line names a range the new state does not hold,
    so it takes none (c4 #159; range-data vector). Through 2026-11-13 the
    patch carried no lists, so a range it added reached the result with its
    frames' C4 IDs gone.

    Nothing follows: a c4m file never ends with a bare C4 ID (ruled
    2026-11-08), so when old and new are identical the result is the empty
    string, as ``c4 diff`` prints nothing. The old ID alone, appended to
    old.c4m, would end the file with a bare ID, which core 1.0.27's readers
    refuse ("empty patch section").

    Returns:
        c4m patch text (str), starting with the base C4 ID line, or "" when
        there is nothing to patch

    Raises:
        ValueError: either manifest is a fragment (its ``base`` is set),
            naming the base. A fragment is a patch over a base kept
            elsewhere, not a tree; apply it to the state it names first
            (``apply_patch``). Through 1.0.27 a fragment was taken
            for the tree of its section alone: ``patch_diff(A, fragment)``
            wrote a patch removing every file only the base held. Also
            raised, naming each, for a folder both sides hold that either
            carries by reference (no children listed), unless both carry it
            by the same C4 ID: c4py reads no store for listings and can't
            look inside it.
    """
    _refuse_fragment(old, "patch_diff")
    _refuse_fragment(new, "patch_diff")
    _refuse_blind(old, new)
    old_id = old.compute_c4id()

    old_map = _entry_paths(old.entries)
    new_map = _entry_paths(new.entries)

    patch_entries: list[Entry] = []
    emitted: set[str] = set()  # paths with a line in the patch

    def emit(path: str, entry: Entry) -> None:
        # Every folder above it has its line first. One not emitted yet is
        # the same on both sides, or it would have been: its path sorts
        # before those of what it holds.
        at = path.find("/")
        while 0 <= at < len(path) - 1:
            folder = path[:at + 1]
            if folder not in emitted:
                emitted.add(folder)
                patch_entries.append(new_map[folder])
            at = path.find("/", at + 1)
        emitted.add(path)
        patch_entries.append(entry)

    removals: set[int] = set()  # id() of the removal lines emitted
    removed_dirs: list[str] = []  # removed directories, whose line alone removes them

    # Gather all unique paths
    all_paths = sorted(set(list(old_map.keys()) + list(new_map.keys())))

    for path in all_paths:
        old_entry = old_map.get(path)
        new_entry = new_map.get(path)

        if new_entry is not None and old_entry is None:
            # Addition — emit new entry
            emit(path, new_entry)
        elif old_entry is not None and new_entry is None:
            # Removal — re-emit old entry (exact duplicate = removal). A
            # removed directory's line alone removes it and everything under
            # it, so nothing under it is restated: a directory restated with
            # children under it is deepened, never removed (erratum
            # 2026-07-31), and the patch would keep it. Through 1.0.26 its
            # children were restated too, so the directory survived, empty.
            # Paths sort before their descendants, so a removed parent is
            # always seen first.
            if any(path.startswith(d) for d in removed_dirs):
                continue
            emit(path, old_entry)
            removals.add(id(old_entry))
            if path.endswith("/"):
                removed_dirs.append(path)
        elif old_entry is not None and new_entry is not None:
            if _entries_identical(old_entry, new_entry):
                # Identical — skip (no change; emit writes a folder's line
                # when something under it changed)
                continue
            else:
                # Modification — emit new entry
                emit(path, new_entry)

    # The patch section is canonical c4m text: files before directories,
    # then natural sort, within each directory (SPECIFICATION.md; the shared
    # changeset vector, c4 #175). Through 2026-11-16 the entries kept sorted
    # path order, so a directory came before its sibling files and the
    # changeset's bytes were not ``c4 diff``'s. The sort keeps the same
    # Entry objects, so the removal marks above still hold.
    section = Manifest(patch_entries)
    section.sort_entries()
    patch_entries = section.entries

    if not patch_entries:
        return ""

    # Build output: base C4 ID line + patch entries
    lines: list[str] = [str(old_id)]
    for entry in patch_entries:
        lines.append(entry.format())
    lists = range_data_for(
        patch_entries, new._range_data, skip=lambda e: id(e) in removals
    )
    for key in sorted(lists, key=str):
        lines.append(str(lists[key]))
    lines.append("")  # trailing newline
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Patch tree for apply_patch
# ---------------------------------------------------------------------------

class _PatchNode:
    """Tree node for patch application. ``restated`` marks a folder whose
    line the patch adds or changes, with a C4 ID and children under it: the
    line is checked once the patch is applied (_check_restated)."""

    __slots__ = ("entry", "children", "restated")

    def __init__(self, entry: Entry | None = None) -> None:
        self.entry = entry
        self.children: dict[str, _PatchNode] = {}
        self.restated = False


def _build_patch_tree(entries: list[Entry]) -> _PatchNode:
    """Build a tree from a flat entry list. An entry with no folder above it
    at the depth before its own is refused, naming it."""
    root = _PatchNode()
    stack: list[_PatchNode] = [root]

    for e in entries:
        # Trim stack to correct depth
        if e.depth + 1 < len(stack):
            stack = stack[:e.depth + 1]
        if not 0 <= e.depth < len(stack):
            raise ValueError(
                f"invalid entry: {e.name!r} at depth {e.depth} has no parent "
                f"directory at depth {e.depth - 1}"
            )
        parent = stack[e.depth]

        node = _PatchNode(entry=e)
        parent.children[e.name] = node

        if e.is_dir():
            while len(stack) <= e.depth + 1:
                stack.append(root)  # placeholder
            stack[e.depth + 1] = node

    return root


def _apply_patch_tree(base: _PatchNode, patch: _PatchNode, folder: str = "") -> None:
    """Recursively apply patch changes to a base tree. ``folder`` is the
    base node's path, "" at the root."""
    for name, p_node in list(patch.children.items()):
        b_node = base.children.get(name)

        if b_node is None:
            # Addition — graft entire subtree
            base.children[name] = p_node
            _mark_restated(p_node)
            continue

        # Check if exact match (removal). A restatement that declares
        # children under it is deepening that directory, not removing it:
        # breadth-first discovery learns a directory's children before it
        # learns anything about the directory itself, so its parent line is
        # necessarily unchanged. Falling through clobbers with an identical
        # entry (a no-op) and recurses to merge the new children.
        # (Erratum 2026-07-31; mirrors the Go reference.)
        if not p_node.children and b_node.entry is not None and p_node.entry is not None:
            if _entries_identical(b_node.entry, p_node.entry):
                del base.children[name]
                continue

        # The patch lists only what changes in a folder. Where the base
        # carries that folder by reference, the rest of it can't be seen,
        # and the patch's children would be taken for all of it.
        was = b_node.entry
        if (p_node.children and not b_node.children
                and was is not None and was.is_dir()
                and p_node.entry is not None and p_node.entry.is_dir()
                and was.c4id is not None and not was.c4id.is_nil()
                and str(was.c4id) != _EMPTY_LISTING_ID):
            raise _cant_look_inside("apply_patch", {folder + name: was.c4id})

        # Another C4 ID with nothing listed under it, where the base lists
        # the folder's children: kept, they would sit under a line naming
        # others, and the patch doesn't say whether they are to go.
        if (b_node.children and not p_node.children
                and was is not None and was.is_dir()
                and p_node.entry is not None and p_node.entry.is_dir()
                and not _null_id(was) and not _null_id(p_node.entry)
                and was.c4id != p_node.entry.c4id):
            raise ValueError(
                f"the folder {folder + name} is restated by the C4 ID {p_node.entry.c4id} "
                "with nothing listed under it, where the state lists the children of "
                f"{was.c4id}, so the patch is refused; list the children that change"
            )

        # Clobber — replace entry
        b_node.entry = p_node.entry

        # For directories, recurse to apply child-level changes
        if (b_node.entry is not None and b_node.entry.is_dir()
                and p_node.entry is not None and p_node.entry.is_dir()):
            # A line restated byte for byte is context for what is listed
            # under it, and stands as stated (deepen vector). A changed one
            # states new values, which are checked.
            if (p_node.children and was is not None and not _null_id(p_node.entry)
                    and not _entries_identical(was, p_node.entry)):
                b_node.restated = True
            _apply_patch_tree(b_node, p_node, folder + name)


def _null_id(e: Entry) -> bool:
    return e.c4id is None or e.c4id.is_nil()


def _mark_restated(node: _PatchNode) -> None:
    """Mark every folder of an added subtree that lists children under a
    C4 ID."""
    if node.entry is None or not node.entry.is_dir() or not node.children:
        return
    node.restated = not _null_id(node.entry)
    for child in node.children.values():
        _mark_restated(child)


def _check_restated(m: Manifest, restated: set[int]) -> None:
    """Refuse a folder of *m*, among those whose id() is in ``restated``,
    whose stated C4 ID is not that of its one-level listing in *m*, or whose
    stated size, when not null, is not the one its contents in *m* give.
    Nothing in *m* is changed: the line and what is listed disagree about
    what the folder is, and the patch doesn't say which is right. As the Go
    reference's checkRestated.
    """
    if not restated:
        return
    for i, (path, folder) in enumerate(m._flat_entries()):
        if id(folder) not in restated:
            continue
        end = i + 1
        while end < len(m.entries) and m.entries[end].depth > folder.depth:
            end += 1
        under = m.entries[i + 1:end]
        found_id = _listing_id([e for e in under if e.depth == folder.depth + 1])
        found_size = folder.size
        if folder.size >= 0:
            tree = [copy(e) for e in (folder, *under)]
            tree[0].size = NULL_SIZE
            _propagate_metadata(tree)
            found_size = tree[0].size
        if found_id != folder.c4id or found_size != folder.size:
            raise ValueError(
                f"the folder {path}/ states size {format_size(folder.size)} and C4 ID "
                f"{folder.c4id}; what it holds after the patch gives size "
                f"{format_size(found_size)} and C4 ID {found_id}: its line is not the "
                "folder it lists, so the patch is refused"
            )


def _flatten_patch_tree(
    node: _PatchNode, depth: int, result: list[Entry], restated: set[int]
) -> None:
    """Convert a tree back to a flat entry list, adding the id() of each
    restated folder's entry to ``restated``."""
    for child in node.children.values():
        if child.entry is not None:
            e = deepcopy(child.entry)
            e.depth = depth
            result.append(e)
            if child.restated:
                restated.add(id(e))
            if child.entry.is_dir():
                _flatten_patch_tree(child, depth + 1, result, restated)


def apply_patch(base: Manifest, patch_entries: list[Entry] | Manifest) -> Manifest:
    """Apply patch entries to a base manifest.

    Semantics:
    - Exact duplicate of base entry, with no children in the patch -> removal
      (entry and children deleted)
    - Exact duplicate of a directory, with children in the patch -> deepening
      (entry unchanged; children applied recursively; erratum 2026-07-31)
    - Same path, different content -> modification (replace entry, recurse for dirs)
    - New path -> addition

    A folder line the patch adds or changes, with a C4 ID and children under
    it, must state the C4 ID of what the folder holds once the patch is
    applied and, unless null, its size. Both are checked, and never derived
    again to make them fit. A line restated byte for byte is not checked.

    The result carries the ID list (inline range data) of every range it
    holds, from the base or, when the patch is given as a Manifest, the
    patch, and no list for a range it does not hold: a range the patch
    removes takes its list with it, as Go's ``ApplyPatch``
    (``c4m/operations.go``, c4 #159) keeps them. Through 2026-11-13 the
    result first kept no lists, then every list of base and patch, so a
    removed range's list outlived it (range-data vector, ``remove-chain``).

    Args:
        base: the manifest to patch
        patch_entries: entries from the patch section, or the patch section
            as a Manifest (its range data then joins the result's)

    Returns:
        New manifest with patch applied

    Raises:
        ValueError: ``base`` is a fragment (its ``base`` is set); or the
            patch is a fragment, given as a Manifest, that names a state
            other than ``base``'s C4 ID. Both are named. A fragment applied
            onto the state it names is that fragment made whole. Through
            1.0.27 the named state was never checked, so a patch made
            for one tree was applied to another, an empty one included.
            Also raised, naming it, for an entry of either with no folder
            above it (through 1.0.28, an IndexError).
            Also raised, naming it, for a folder ``base`` carries by
            reference (its line and C4 ID, no children listed) that the
            patch changes something under. Through 1.0.28 the result held
            only what the patch named there.
            Also raised, naming the folder and both sizes and C4 IDs, for a
            folder line that is not the folder it lists (above). Through
            1.0.28 such a patch was applied, its line kept as stated.
            Also raised, naming the folder and both C4 IDs, for a folder
            ``base`` lists children under that the patch restates by another
            C4 ID with nothing listed under it: which children it means is
            not here. Through 1.0.28 the old children were kept under the
            new C4 ID.
    """
    _refuse_fragment(base, "apply_patch")
    if isinstance(patch_entries, Manifest) and patch_entries.base is not None:
        have = base.compute_c4id()
        if have != patch_entries.base:
            raise ValueError(
                f"the patch names base {patch_entries.base}; the state given "
                f"is {have}: apply_patch applies a patch only onto the state "
                "it names"
            )
    patch_range: dict[C4ID, object] = {}
    if isinstance(patch_entries, Manifest):
        patch_range = patch_entries._range_data
        patch_entries = patch_entries.entries

    base_tree = _build_patch_tree(base.entries)
    patch_tree = _build_patch_tree(patch_entries)
    _apply_patch_tree(base_tree, patch_tree)

    entries: list[Entry] = []
    restated: set[int] = set()
    _flatten_patch_tree(base_tree, 0, entries, restated)

    result = Manifest(entries=entries)
    result.sort_entries()
    _check_restated(result, restated)
    result._range_data = range_data_for(result.entries, base._range_data, patch_range)
    return result


def resolve_chain(manifest: Manifest) -> Manifest:
    """Resolve all patches in a manifest to produce the final state.

    A c4m file can contain a base manifest followed by patches (separated by
    bare C4 ID lines). This function applies all patches sequentially.

    Equivalent to: c4 patch project.c4m

    Args:
        manifest: a manifest that may contain patch chains (patch_sections attribute)

    Returns:
        The fully resolved manifest (final state after all patches)

    Raises:
        ValueError: the manifest is a fragment (its ``base`` is set), naming
            the base: c4py reads no store for it, so it can't resolve the
            chain. Through 1.0.27 the fragment was returned as if
            resolved.
    """
    _refuse_fragment(manifest, "resolve_chain")
    sections = getattr(manifest, "patch_sections", None)
    if not sections or len(sections) <= 1:
        return manifest

    # First section is the base. The manifest's range data (inline ID
    # lists) holds every section's lists; the resolved state carries the
    # lists of the ranges it holds, from whichever section carried them,
    # as Go's ResolvePatchChain keeps them (c4 #159).
    current = Manifest(entries=list(sections[0]))

    # Apply subsequent patches
    for i in range(1, len(sections)):
        current = apply_patch(current, list(sections[i]))

    current._range_data = range_data_for(current.entries, manifest._range_data)
    return current


def log_chain(manifest: Manifest) -> list[PatchInfo]:
    """Enumerate patches in a manifest chain.

    Equivalent to: c4 log project.c4m

    Returns:
        List of PatchInfo, one per version (base + each patch)

    Raises:
        ValueError: the manifest is a fragment (its ``base`` is set), naming
            the base. Through 1.0.27 its section was listed as the
            first version, with the C4 ID of the section alone.
    """
    _refuse_fragment(manifest, "log_chain")
    sections = getattr(manifest, "patch_sections", None)
    if not sections:
        # No patch chain — treat the entire manifest as the base
        info = PatchInfo(
            index=1,
            c4id=manifest.compute_c4id(),
            is_base=True,
            entry_count=len(manifest.entries),
        )
        return [info]

    result: list[PatchInfo] = []
    current = Manifest(entries=list(sections[0]))

    # Base section
    base_info = PatchInfo(
        index=1,
        c4id=current.compute_c4id(),
        is_base=True,
        entry_count=len(current.entries),
    )
    result.append(base_info)

    # Subsequent patches
    for i in range(1, len(sections)):
        patch_entries = list(sections[i])

        # Compute stats by diffing before/after
        prev_map = _entry_paths(current.entries)
        current = apply_patch(current, patch_entries)
        curr_map = _entry_paths(current.entries)

        added = 0
        removed = 0
        modified = 0

        for path in curr_map:
            if path not in prev_map:
                added += 1
        for path in prev_map:
            if path not in curr_map:
                removed += 1
            elif path in curr_map and not _entries_identical(prev_map[path], curr_map[path]):
                modified += 1

        patch_info = PatchInfo(
            index=i + 1,
            c4id=current.compute_c4id(),
            added=added,
            removed=removed,
            modified=modified,
            entry_count=len(current.entries),
        )
        result.append(patch_info)

    return result


# ---------------------------------------------------------------------------
# Three-way merge
# ---------------------------------------------------------------------------


@dataclass
class Conflict:
    """A merge conflict between two manifest entries at the same path.

    When two manifests modify the same entry differently, the winning entry
    (last-write-wins) goes into the merged manifest and the losing entry
    is recorded here. The Go CLI writes the loser with a .conflict suffix.
    """

    path: str
    local_entry: Entry | None
    remote_entry: Entry | None


def _merge_equal(a: Entry, b: Entry) -> bool:
    """Return True if two entries represent the same content.

    For files, this means the same C4 ID. For directories, existence is
    sufficient. For symlinks, same target. For flow links, same direction
    and target.
    """
    if a.is_dir() != b.is_dir():
        return False
    if a.is_dir():
        return a.flow_direction == b.flow_direction and a.flow_target == b.flow_target
    if a.is_symlink() or b.is_symlink():
        return a.is_symlink() == b.is_symlink() and a.target == b.target
    # A file whose C4 ID is null names no content, so two such files are the
    # same change only when their lines are identical: a null is "not
    # known", never "the same". The Go reference compares C4 IDs alone.
    if a.c4id is None or b.c4id is None or a.c4id.is_nil() or b.c4id.is_nil():
        return a.canonical() == b.canonical()
    return a.c4id == b.c4id


# The clock merge reads, once per call, for the time of the folders it
# changes. Tests set it.
def _merge_now() -> datetime:
    return datetime.now(timezone.utc)


def _report_kind_clashes(
    merged: dict[str, Entry],
    conflicts: list[Conflict],
    local_map: dict[str, Entry],
    remote_map: dict[str, Entry],
) -> None:
    """Report each name the merge holds both as a file (p) and as a folder
    (p/), one from each side, as a conflict on p, both entries kept as they
    are. Where p already has a conflict it is completed rather than a second
    one recorded. As the Go reference's reportKindClashes."""
    for p in sorted(q for q in merged if not q.endswith("/") and q + "/" in merged):
        d = p + "/"
        lf, ld, rf, rd = p in local_map, d in local_map, p in remote_map, d in remote_map
        if lf and not ld and rd and not rf:
            loc, rem = local_map[p], remote_map[d]
        elif ld and not lf and rf and not rd:
            loc, rem = local_map[d], remote_map[p]
        else:
            continue
        for c in conflicts:
            if c.path in (p, d):
                c.path = p
                if c.local_entry is None:
                    c.local_entry = loc
                if c.remote_entry is None:
                    c.remote_entry = rem
                break
        else:
            conflicts.append(Conflict(path=p, local_entry=loc, remote_entry=rem))


def _refuse_unseen(
    base: Manifest,
    local: Manifest,
    remote: Manifest,
    base_map: dict[str, Entry],
    local_map: dict[str, Entry],
    remote_map: dict[str, Entry],
) -> None:
    """Refuse a merge whose answer depends on what a folder carried by
    reference holds, naming each such folder. As the Go reference's
    unseenInMerge."""
    ms = (base, local, remote)
    maps = (base_map, local_map, remote_map)
    refs = [{id(e) for _, e in _one_line_folders(m)} for m in ms]
    if not any(refs):
        return
    unseen: dict[str, C4ID | None] = {}
    for p in sorted(set().union(*maps)):
        lines = [m.get(p) for m in maps]
        if not any(e is not None and e.is_dir() for e in lines):
            continue
        by_ref = [e is not None and id(e) in ref for e, ref in zip(lines, refs)]

        def is_whole(n: int, p: str = p) -> bool:
            e = maps[n][p]
            at = next(i for i, x in enumerate(ms[n].entries) if x is e)
            children = _get_directory_children(ms[n].entries, e, at)
            return bool(children) and _listing_id(children) == e.c4id

        if _needs_listing(lines, by_ref, is_whole):
            unseen[p] = next(e.c4id for e, r in zip(lines, by_ref) if r and e is not None)
    if unseen:
        raise _cant_look_inside("merge", unseen)


def _needs_listing(
    lines: list[Entry | None], by_ref: list[bool], is_whole: Callable[[int], bool]
) -> bool:
    """Whether merging one folder needs the listing of one carried by
    reference. ``lines`` is its line in base, local and remote (None where
    an input lacks it), ``by_ref`` which of them carry it by reference, and
    ``is_whole(n)`` says whether what input n lists under it is the listing
    its C4 ID names. _share_listings has run. It does not where:

    - only one side has the folder and the base doesn't: its line is kept;
    - the base doesn't have it, and both sides have the same folder by C4
      ID, which one of them lists: what it lists is the result;
    - every input that has it carries the same folder, by C4 ID: its line is
      kept, or it is gone where one side removed it;
    - the base and one side carry the same folder and the other side's is
      listed: that side's folder is the result, whole.

    As the Go reference's needsListing.
    """
    b, loc, r = lines
    b_ref, loc_ref, r_ref = by_ref
    if not any(by_ref) or (b is None and (loc is None or r is None)):
        return False
    if all(ref or e is None for e, ref in zip(lines, by_ref)):
        return len({e.c4id for e in lines if e is not None}) > 1
    if loc is None or r is None:
        return True
    if b is None:
        return loc.c4id != r.c4id or not is_whole(2 if loc_ref else 1)
    if b_ref:
        if loc_ref:
            return b.c4id != loc.c4id
        if r_ref:
            return b.c4id != r.c4id
    return True


def _share_listings(*inputs: Manifest) -> list[Manifest]:
    """The inputs, with every folder one of them carries by reference listed
    from another that lists the folder at the same path with the same C4 ID:
    one C4 ID is one listing. The children are checked against it before they
    are used, and a listing that names a folder with a null C4 ID is never
    shared: what that folder holds was never stated, so two inputs with this
    listing can still differ in it. The inputs are not changed. As the Go
    reference's shareListings."""
    ms = list(inputs)
    shared = True
    while shared:
        shared = False
        wanted = {path for m in ms for path, _ in _one_line_folders(m)}
        if not wanted:
            break
        listed: dict[str, list[list[Entry]]] = {}  # path -> each input's children there
        for m in ms:
            for i, (path, e) in enumerate(m._flat_entries()):
                if path not in wanted or not e.is_dir() or e.c4id is None or e.c4id.is_nil():
                    continue
                children = _get_directory_children(m.entries, e, i)
                if children and all(
                    not c.is_dir() or (c.c4id is not None and not c.c4id.is_nil())
                    for c in children
                ):
                    listed.setdefault(path, []).append(children)
        for n, m in enumerate(ms):
            found: dict[int, list[Entry]] = {}
            for path, e in _one_line_folders(m):
                for children in listed.get(path, []):
                    # Another listing is another folder, or this one in part.
                    if _listing_id(children) == e.c4id:
                        found[id(e)] = children
                        break
            if not found:
                continue
            grown = Manifest()
            for e in m.entries:
                grown.entries.append(e)
                grown.entries.extend(deepcopy(found.get(id(e), [])))
            grown._range_data = m._range_data
            ms[n] = grown
            shared = True
    return ms


def _listing_id(children: list[Entry]) -> C4ID:
    """The C4 ID of the listing that holds one folder's children."""
    listing = Manifest(entries=deepcopy(children))
    for e in listing.entries:
        e.depth = 0
    return listing.compute_c4id()


def _carried_whole(path: str, inputs: list[tuple[dict[str, Entry], set[int]]]) -> bool:
    """Whether the folder at path, which the merge result lists nothing
    under, is what each input that has it says: nothing listed under it there
    either, and one C4 ID throughout. (Where one of them is null, what the
    folder holds was never stated, and its line is kept.) Each input is its
    entries by path and the id() of those that list children. As the Go
    reference's carriedWhole."""
    ids: list[C4ID | None] = []
    for by_path, parents in inputs:
        e = by_path.get(path)
        if e is None:
            continue
        if id(e) in parents:
            return False
        ids.append(None if e.c4id is None or e.c4id.is_nil() else e.c4id)
    return None in ids or len(set(ids)) <= 1


def _parents(m: Manifest) -> set[int]:
    """The id() of every folder of *m* that lists children."""
    return {
        id(e) for e, after in zip(m.entries, m.entries[1:])
        if e.is_dir() and after.depth > e.depth
    }


def _conflict_name(path: str) -> str:
    """Append '.conflict' to a path, preserving directory trailing slash."""
    if path.endswith("/"):
        return path[:-1] + ".conflict/"
    return path + ".conflict"


def _path_to_depth(full_path: str) -> int:
    """Return the depth of an entry given its full path."""
    clean = full_path
    if clean.endswith("/"):
        clean = clean[:-1]
    return clean.count("/")


def _path_entry_name(full_path: str) -> str:
    """Return the Name field (last component) for a full path."""
    is_dir = full_path.endswith("/")
    clean = full_path.rstrip("/")
    idx = clean.rfind("/")
    name = clean if idx < 0 else clean[idx + 1:]
    if is_dir:
        name += "/"
    return name


def _ensure_dirs(m: dict[str, Entry]) -> None:
    """Create directory entries for any parent paths implied but not present."""
    dirs_to_add: list[str] = []
    for p in list(m.keys()):
        parts = p.rstrip("/").split("/")
        for i in range(1, len(parts)):
            dir_path = "/".join(parts[:i]) + "/"
            if dir_path not in m:
                dirs_to_add.append(dir_path)

    for d in dirs_to_add:
        if d in m:
            continue
        name = _path_entry_name(d)
        m[d] = Entry(
            name=name,
            mode=0o40755,
            size=-1,
            depth=_path_to_depth(d),
        )


def _rebuild_manifest(m: dict[str, Entry]) -> Manifest:
    """Construct a Manifest from a full-path -> entry map."""
    paths = sorted(m.keys())
    entries: list[Entry] = []
    for p in paths:
        e = deepcopy(m[p])
        e.name = _path_entry_name(p)
        e.depth = _path_to_depth(p)
        entries.append(e)

    return Manifest(entries=entries)


def _add_conflict(
    merged: dict[str, Entry],
    conflicts: list[Conflict],
    path: str,
    local: Entry | None,
    remote: Entry | None,
) -> None:
    """Add both versions to the merged map and record the conflict.

    The version with the newer timestamp keeps the original name; the other
    gets a '.conflict' suffix. If one side is None (delete-vs-modify), only
    the surviving version is included.
    """
    conflicts.append(Conflict(path=path, local_entry=local, remote_entry=remote))

    if local is None and remote is not None:
        merged[path] = deepcopy(remote)
        return
    if remote is None and local is not None:
        merged[path] = deepcopy(local)
        return
    if local is None or remote is None:
        return

    # LWW: newer timestamp keeps the original name
    winner, loser = local, remote
    if remote.timestamp > local.timestamp:
        winner, loser = remote, local

    merged[path] = deepcopy(winner)

    # Preserve the losing version with a .conflict suffix
    conflict_path = _conflict_name(path)
    merged[conflict_path] = deepcopy(loser)


def merge(
    base: Manifest | None,
    local: Manifest,
    remote: Manifest,
) -> tuple[Manifest, list[Conflict]]:
    """Three-way merge of two manifests against a common base.

    If base is None, uses an empty manifest as the base (first sync).
    Conflicts are resolved with last-write-wins (LWW): the newer entry
    keeps the original name, the older gets a .conflict suffix. A file on
    one side and a folder of the same name on the other is a conflict on
    that name, both entries kept as they are: the result then names both,
    which no folder can hold, so resolve every conflict before using it. A
    file whose C4 ID is null is the same change as another only when their
    lines are identical. Every folder the merge changes has the size and C4
    ID derived from what the result holds and the time of the merge. A
    folder whose derived C4 ID equals the same folder's in any input is
    unchanged and keeps that input's time, a null one included; through
    1.0.28 one unchanged from the remote side alone took the merge's time.

    A folder carried by reference (its line and C4 ID, no children listed)
    is merged as it stands where the answer doesn't depend on what it holds:
    both sides have it by one C4 ID, only one side has it, or the base and
    one side carry it unchanged and the other side lists it. A listing one
    input has answers for the same folder in another. Otherwise merge
    refuses. Through 1.0.28 such a folder was taken for an empty one and its
    files were left out, silently.

    A folder the merge leaves with nothing in it is an empty folder, size 0
    with the empty listing's C4 ID. Through 1.0.28 it kept its line, C4 ID
    included, and so read as the folder it had been, by reference.

    Equivalent to: c4 merge path1 path2

    Args:
        base: common ancestor manifest (None for union)
        local: first manifest
        remote: second manifest

    Returns:
        Tuple of (merged manifest, list of conflicts)

    Reference: github.com/Avalanche-io/c4/c4m/merge.go

    Raises:
        ValueError: any of the three is a fragment (its ``base`` is set),
            naming the base. Through 1.0.27 a fragment was merged
            as the tree of its section alone, and the result read as whole.
            Also raised, naming each, for a folder carried by reference
            whose contents the answer depends on: c4py reads no store for
            listings.
    """
    for m in (base, local, remote):
        if m is not None:
            _refuse_fragment(m, "merge")
    if base is None:
        base = Manifest()
    base, local, remote = _share_listings(base, local, remote)

    base_map = _entry_paths(base.entries)
    local_map = _entry_paths(local.entries)
    remote_map = _entry_paths(remote.entries)
    _refuse_unseen(base, local, remote, base_map, local_map, remote_map)

    # Collect all unique paths
    all_paths = sorted(
        set(list(base_map.keys()) + list(local_map.keys()) + list(remote_map.keys()))
    )

    merged: dict[str, Entry] = {}
    conflicts: list[Conflict] = []

    for p in all_paths:
        b: Entry | None = base_map.get(p)
        loc: Entry | None = local_map.get(p)
        r: Entry | None = remote_map.get(p)

        # Only one side has it
        if b is None and loc is not None and r is None:
            merged[p] = deepcopy(loc)
        elif b is None and loc is None and r is not None:
            merged[p] = deepcopy(r)

        # Both added
        elif b is None and loc is not None and r is not None:
            if _merge_equal(loc, r):
                merged[p] = deepcopy(loc)
            else:
                _add_conflict(merged, conflicts, p, loc, r)

        # All three exist
        elif b is not None and loc is not None and r is not None:
            loc_changed = not _merge_equal(b, loc)
            r_changed = not _merge_equal(b, r)
            if not loc_changed and not r_changed:
                merged[p] = deepcopy(b)
            elif loc_changed and not r_changed:
                merged[p] = deepcopy(loc)
            elif not loc_changed and r_changed:
                merged[p] = deepcopy(r)
            else:
                if _merge_equal(loc, r):
                    merged[p] = deepcopy(loc)  # converged
                else:
                    _add_conflict(merged, conflicts, p, loc, r)

        # Remote deleted
        elif b is not None and loc is not None and r is None:
            if _merge_equal(b, loc):
                pass  # unchanged locally, remote deleted -> delete
            else:
                _add_conflict(merged, conflicts, p, loc, None)

        # Local deleted
        elif b is not None and loc is None and r is not None:
            if _merge_equal(b, r):
                pass  # unchanged remotely, local deleted -> delete
            else:
                _add_conflict(merged, conflicts, p, None, r)

        # Both deleted
        elif b is not None and loc is None and r is None:
            pass  # agreement: both deleted

    # A file and a folder of one name, one from each side, are a conflict
    # too. Their paths differ by the folder's trailing slash, so the
    # per-path cases above never compare them; through 1.0.26 nothing was
    # reported and the result named both, which no folder can hold.
    _report_kind_clashes(merged, conflicts, local_map, remote_map)

    # Ensure parent directories exist
    _ensure_dirs(merged)

    result = _rebuild_manifest(merged)
    # Every folder the merge changes has the size and C4 ID derived from
    # what the result holds. One that is then the same folder as an input's,
    # by C4 ID, is unchanged and keeps that input's time: the line it was
    # merged from first, then local, remote and base. Any other takes the
    # time of the merge. One that lists nothing keeps its line where every
    # input gives it that way, and is otherwise a folder the merge emptied.
    # Through 1.0.26 a merged folder kept one input's line.
    entries = result.entries
    paths = sorted(merged)  # the order _rebuild_manifest gives the entries
    inputs = [
        (local_map, _parents(local)), (remote_map, _parents(remote)), (base_map, _parents(base))
    ]
    parents = _parents(result)
    dirs: list[tuple[int, object]] = [
        (i, e.c4id) for i, e in enumerate(entries)
        if e.is_dir() and (id(e) in parents or not _carried_whole(paths[i], inputs))
    ]
    now = _merge_now().astimezone(timezone.utc).replace(microsecond=0)

    def changed_time(i: int) -> datetime:
        for by_path, _ in inputs:
            e = by_path.get(paths[i])
            if e is not None and e.c4id == entries[i].c4id:
                return e.timestamp
        return now

    _derive_dirs(entries, dirs, changed_time)
    # The ID lists of the ranges the result holds, from whichever input
    # carried them, as Go's Merge keeps them (c4 #159). _rebuild_manifest
    # works from entries only; through 2026-11-13 the lists were dropped.
    result._range_data = range_data_for(
        result.entries, base._range_data, local._range_data, remote._range_data
    )
    return result, conflicts
