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

from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone

from .entry import Entry
from .id import C4ID
from .manifest import Manifest, _by_reference, _derive_dirs, _refuse_fragment, range_data_for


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
            (``apply_patch``).
    """
    _refuse_fragment(a, "diff")
    _refuse_fragment(b, "diff")
    a_map = _entry_paths(a.entries)
    b_map = _entry_paths(b.entries)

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
    blind = []
    for path in sorted((set(old_ref) | set(new_ref)) & old_dirs & new_dirs):
        a, b = old_ref.get(path, False), new_ref.get(path, False)
        if a is not False and b is not False and a is not None and a == b:
            continue  # the same folder by reference on both sides
        c4id = a if a is not False else b
        blind.append(f"  {path}/: {c4id if c4id is not None else 'no C4 ID, size unknown'}")
    if blind:
        raise ValueError(
            f"patch_diff can't look inside {len(blind)} folder"
            f"{'' if len(blind) == 1 else 's'} carried by reference (no children "
            "listed), and c4py reads no store for listings; give both sides "
            "with their children listed:\n" + "\n".join(blind)
        )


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
            (``apply_patch``). Through the 1.0.28 gate a fragment was taken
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
    removals: set[int] = set()  # id() of the removal lines emitted
    removed_dirs: list[str] = []  # removed directories, whose line alone removes them

    # Gather all unique paths
    all_paths = sorted(set(list(old_map.keys()) + list(new_map.keys())))

    for path in all_paths:
        old_entry = old_map.get(path)
        new_entry = new_map.get(path)

        if new_entry is not None and old_entry is None:
            # Addition — emit new entry
            patch_entries.append(new_entry)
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
            patch_entries.append(old_entry)
            removals.add(id(old_entry))
            if path.endswith("/"):
                removed_dirs.append(path)
        elif old_entry is not None and new_entry is not None:
            if _entries_identical(old_entry, new_entry):
                # Identical — skip (no change)
                continue
            else:
                # Modification — emit new entry
                patch_entries.append(new_entry)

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
    """Tree node for patch application."""

    __slots__ = ("entry", "children")

    def __init__(self, entry: Entry | None = None) -> None:
        self.entry = entry
        self.children: dict[str, _PatchNode] = {}


def _build_patch_tree(entries: list[Entry]) -> _PatchNode:
    """Build a tree from a flat entry list."""
    root = _PatchNode()
    stack: list[_PatchNode] = [root]

    for e in entries:
        # Trim stack to correct depth
        if e.depth + 1 < len(stack):
            stack = stack[:e.depth + 1]
        parent = stack[e.depth]

        node = _PatchNode(entry=e)
        parent.children[e.name] = node

        if e.is_dir():
            while len(stack) <= e.depth + 1:
                stack.append(root)  # placeholder
            stack[e.depth + 1] = node

    return root


def _apply_patch_tree(base: _PatchNode, patch: _PatchNode) -> None:
    """Recursively apply patch changes to a base tree."""
    for name, p_node in list(patch.children.items()):
        b_node = base.children.get(name)

        if b_node is None:
            # Addition — graft entire subtree
            base.children[name] = p_node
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

        # Clobber — replace entry
        b_node.entry = p_node.entry

        # For directories, recurse to apply child-level changes
        if (b_node.entry is not None and b_node.entry.is_dir()
                and p_node.entry is not None and p_node.entry.is_dir()):
            _apply_patch_tree(b_node, p_node)


def _flatten_patch_tree(node: _PatchNode, depth: int, result: list[Entry]) -> None:
    """Convert a tree back to a flat entry list."""
    for child in node.children.values():
        if child.entry is not None:
            e = deepcopy(child.entry)
            e.depth = depth
            result.append(e)
            if child.entry.is_dir():
                _flatten_patch_tree(child, depth + 1, result)


def apply_patch(base: Manifest, patch_entries: list[Entry] | Manifest) -> Manifest:
    """Apply patch entries to a base manifest.

    Semantics:
    - Exact duplicate of base entry, with no children in the patch -> removal
      (entry and children deleted)
    - Exact duplicate of a directory, with children in the patch -> deepening
      (entry unchanged; children applied recursively; erratum 2026-07-31)
    - Same path, different content -> modification (replace entry, recurse for dirs)
    - New path -> addition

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
            onto the state it names is that fragment made whole. Through the
            1.0.28 gate the named state was never checked, so a patch made
            for one tree was applied to another, an empty one included.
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
    _flatten_patch_tree(base_tree, 0, entries)

    result = Manifest(entries=entries)
    result.sort_entries()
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
            chain. Through the 1.0.28 gate the fragment was returned as if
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
            the base. Through the 1.0.28 gate its section was listed as the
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
    ID derived from what the result holds and the time of the merge; a
    folder it doesn't change, and one carried by reference, keep their
    lines.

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
            naming the base. Through the 1.0.28 gate a fragment was merged
            as the tree of its section alone, and the result read as whole.
    """
    for m in (base, local, remote):
        if m is not None:
            _refuse_fragment(m, "merge")
    if base is None:
        base = Manifest()

    base_map = _entry_paths(base.entries)
    local_map = _entry_paths(local.entries)
    remote_map = _entry_paths(remote.entries)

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
    # what the result holds and the time of the merge; one it doesn't
    # change, and one carried by reference (no children listed), keep their
    # lines. Through 1.0.26 a merged folder kept one input's line.
    entries = result.entries
    dirs = [
        (i, e.c4id) for i, e in enumerate(entries)
        if e.is_dir() and i + 1 < len(entries) and entries[i + 1].depth > e.depth
    ]
    _derive_dirs(entries, dirs, _merge_now().astimezone(timezone.utc).replace(microsecond=0))
    # The ID lists of the ranges the result holds, from whichever input
    # carried them, as Go's Merge keeps them (c4 #159). _rebuild_manifest
    # works from entries only; through 2026-11-13 the lists were dropped.
    result._range_data = range_data_for(
        result.entries, base._range_data, local._range_data, remote._range_data
    )
    return result, conflicts
