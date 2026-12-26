"""C4M manifest — a collection of entries describing a filesystem.

A manifest is the in-memory representation of a c4m file. It holds entries
(files, directories, links) with their metadata and C4 IDs.

Reference: github.com/Avalanche-io/c4/c4m/manifest.go
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from fnmatch import fnmatch

from .entry import NULL_SIZE, Entry, _human_size, is_path_name
from .id import C4ID

# The C4 ID of an empty listing: the ID of zero bytes (SPECIFICATION.md,
# "Empty and Unread Directories"). A directory with no listed children and
# this ID is known to be empty.
_EMPTY_LISTING_ID = (
    "c459dsjfscH38cYeXXYogktxf4Cd9ibshE3BHUo6a58hBXmRQdZrAkZzsWcbWtDg5oQstpDuni4Hirj75GEmTc1sFT"
)


class Manifest:
    """A c4m manifest — describes a filesystem as a list of entries.

    Entries are ordered: files before directories at each level,
    then natural sort within each group.
    """

    def __init__(self, entries: list[Entry] | None = None) -> None:
        self.entries: list[Entry] = entries or []
        self.base: C4ID | None = None  # external base reference (patch format)
        self._range_data: dict[C4ID, object] = {}  # inline ID list data keyed by C4 ID
        self.patch_sections: list[object] = []  # patch chain sections

    def __iter__(self) -> Iterator[Entry]:
        return iter(self.entries)

    def __len__(self) -> int:
        return len(self.entries)

    def __getitem__(self, key: int | str) -> Entry:
        if isinstance(key, int):
            return self.entries[key]
        # Path-based lookup
        _refuse_fragment(self, "path lookup")
        for path, entry in self._flat_entries():
            if path == key:
                return entry
        raise KeyError(key)

    def __contains__(self, item: object) -> bool:
        if isinstance(item, str):
            _refuse_fragment(self, "path lookup")
            for path, _ in self._flat_entries():
                if path == item:
                    return True
            return False
        return NotImplemented  # type: ignore[no-any-return]

    def filter(self, pattern_or_func: str | Callable[[str, Entry], bool]) -> Manifest:
        """Return the c4m of the filesystem holding the selected entries.

        If pattern_or_func is a string, glob-match against full path.
        If callable, call with (path, entry) and keep if True.

        The result holds every selected entry and every folder above one,
        each this manifest's own line (copied; this manifest is unchanged):

        - a file, link or range keeps its line as stated, nulls included,
          and a kept range its ID list;
        - a folder keeps its mode; its size and C4 ID are derived from what
          the result holds, never copied, so a folder left with nothing is
          size 0 with the empty listing's C4 ID;
        - a folder whose derived C4 ID equals this manifest's for it is
          unchanged and keeps its stated time, a null one included; any
          other folder takes the time of the call, read once, UTC, whole
          seconds. No time is derived from contents.

        The Go reference's FilterByPath and c4 intersect follow the same
        rule. Through 1.0.26 filter kept only the selected entries, at their
        depths, with none of the folders above them, so its written text
        read back at other paths: under a file, under no folder, or, when a
        predicate kept a folder and a deeper file, under that folder.

        A folder carried by reference (its line and C4 ID, no children
        listed) keeps its line as stated when a pattern selects everything
        in it ("*", "sub*", "sub/*"), and is refused when the selection may
        reach inside it otherwise. A pattern reaches inside unless its text
        before the first of ``*?[`` leads elsewhere; a callable always may.
        Through 1.0.28 what such a folder holds was left out, silently.

        Raises:
            ValueError: the selection may reach inside a folder carried by
                reference, naming each: c4py reads no store for listings.
            ValueError: this manifest is a fragment (its ``base`` is set),
                naming the base. Through 1.0.27 the result dropped
                the base and read as the section alone, a whole tree.
        """
        from copy import deepcopy

        _refuse_fragment(self, "filter")
        keep: Callable[[str, Entry], bool]
        unseen = _one_line_folders(self)
        whole: set[str] = set()  # folders by reference selected with all they hold
        if isinstance(pattern_or_func, str):
            pattern = pattern_or_func
            whole = {p for p, _ in unseen if _selects_all_in(pattern, p)}
            unseen = [(p, e) for p, e in unseen if p not in whole and _may_reach_in(pattern, p)]
            keep = lambda path, entry: path in whole or fnmatch(path, pattern)  # noqa: E731
        else:
            keep = pattern_or_func
        if unseen:
            raise _cant_look_inside("filter", {p: e.c4id for p, e in unseen})

        flat = list(self._flat_entries())
        present: set[str] = set()
        for path, entry in flat:
            if not keep(path, entry):
                continue
            q = path
            while q and q not in present:
                present.add(q)
                q = q.rsplit("/", 1)[0] if "/" in q else ""
        if not present:
            return Manifest()

        now = _filter_now().astimezone(timezone.utc).replace(microsecond=0)
        kept: list[Entry] = []
        stated: dict[int, Entry] = {}  # result index of a folder -> its line here
        for path, entry in flat:
            if path in present:
                if entry.is_dir() and path not in whole:
                    stated[len(kept)] = entry
                kept.append(deepcopy(entry))
        result = Manifest(entries=kept)
        _derive_dirs(kept, [(i, stated[i].c4id) for i in stated], lambda i: now)
        # The ID lists of the ranges kept, as Go's FilterByPath keeps them;
        # through 2026-11-13 the filtered manifest carried none.
        result._range_data = range_data_for(kept, self._range_data)
        return result

    def duplicates(self) -> dict[C4ID, list[str]]:
        """Find entries with the same C4 ID at different paths.

        Returns {c4id: [path1, path2, ...]} for IDs appearing more than once.
        """
        _refuse_fragment(self, "duplicates")
        by_id: dict[C4ID, list[str]] = {}
        for path, entry in self._flat_entries():
            if entry.c4id is None or entry.c4id.is_nil():
                continue
            by_id.setdefault(entry.c4id, []).append(path)
        return {cid: paths for cid, paths in by_id.items() if len(paths) > 1}

    def files(self) -> Iterator[tuple[str, Entry]]:
        """Like flat_entries() but only yields non-directory entries."""
        _refuse_fragment(self, "files")
        return ((p, e) for p, e in self._flat_entries() if not e.is_dir())

    def directories(self) -> Iterator[tuple[str, Entry]]:
        """Like flat_entries() but only yields directory entries."""
        _refuse_fragment(self, "directories")
        return ((p, e) for p, e in self._flat_entries() if e.is_dir())

    def file_count(self) -> int:
        """Number of non-directory entries."""
        _refuse_fragment(self, "file_count")
        return sum(1 for _ in self.files())

    def dir_count(self) -> int:
        """Number of directory entries."""
        _refuse_fragment(self, "dir_count")
        return sum(1 for _ in self.directories())

    def total_size(self) -> int:
        """Total size of all file entries in bytes."""
        _refuse_fragment(self, "total_size")
        total = 0
        for _, entry in self.files():
            if entry.size != NULL_SIZE:
                total += entry.size
        return total

    def human_total(self) -> str:
        """Human-readable total size ('8.4 TB', '256 MB', etc.)."""
        _refuse_fragment(self, "human_total")
        return _human_size(self.total_size())

    def summary(self) -> str:
        """Human-readable summary string.

        Example: '47,123 files, 892 directories, 8.4 TB total, 3,201 unique C4 IDs'
        """
        _refuse_fragment(self, "summary")
        fc = self.file_count()
        dc = self.dir_count()
        ht = self.human_total()
        unique_ids: set[C4ID] = set()
        for _, entry in self.files():
            if entry.c4id is not None and not entry.c4id.is_nil():
                unique_ids.add(entry.c4id)
        uid_count = len(unique_ids)
        return (
            f"{fc:,} files, {dc:,} directories, "
            f"{ht} total, {uid_count:,} unique C4 IDs"
        )

    def sort_entries(self) -> None:
        """Sort entries into canonical order (files before dirs, natural sort).

        Uses hierarchical sorting: sort siblings within each parent, not globally.
        Files sort before directories at each depth level.

        The algorithm first builds parent-child associations by scanning entries
        in their original order (a depth-N+1 entry belongs to the most recent
        depth-N directory preceding it), then sorts siblings and emits in
        depth-first order.

        Reference: github.com/Avalanche-io/c4/c4m/manifest.go
        """
        from .naturalsort import natural_sort_key

        if not self.entries:
            return

        # Phase 1: Build parent-child tree from entry order.
        # Each entry is associated with its parent directory based on position:
        # a depth-N+1 entry belongs to the nearest preceding depth-N directory.
        #
        # children_of maps a parent index (-1 for root) to a list of
        # (entry, original_index) tuples.
        children_of: dict[int, list[tuple[Entry, int]]] = {-1: []}
        # dir_stack tracks the most recent directory at each depth.
        # dir_stack[d] = original index of the current directory at depth d.
        dir_stack: list[int] = []

        for i, entry in enumerate(self.entries):
            # Trim stack to current depth (we've left deeper directories)
            while len(dir_stack) > entry.depth:
                dir_stack.pop()

            # Determine parent
            if entry.depth == 0:
                parent_key = -1
            elif dir_stack:
                parent_key = dir_stack[-1]
            else:
                # Orphan: deeper entry with no parent directory seen yet
                parent_key = -1

            children_of.setdefault(parent_key, []).append((entry, i))

            # If this entry is a directory, push it onto the stack
            if entry.is_dir():
                # Ensure stack is exactly at the right depth
                while len(dir_stack) <= entry.depth:
                    dir_stack.append(-1)
                dir_stack[entry.depth] = i
                children_of.setdefault(i, [])

        # Phase 2: Deduplicate siblings by name (last occurrence wins).
        used = set()
        for parent_key in children_of:
            siblings = children_of[parent_key]
            seen: dict[str, int] = {}
            deduped: list[tuple[Entry, int]] = []
            for child_entry, child_idx in siblings:
                if child_entry.name in seen:
                    old_pos = seen[child_entry.name]
                    used.add(deduped[old_pos][1])
                    deduped[old_pos] = (child_entry, child_idx)
                else:
                    seen[child_entry.name] = len(deduped)
                    deduped.append((child_entry, child_idx))
            children_of[parent_key] = deduped

        # Phase 3: Sort each sibling group and emit depth-first.
        def sort_key(item: tuple[Entry, int]) -> tuple[bool, list[object]]:
            e = item[0]
            return (e.is_dir(), natural_sort_key(e.name))

        result: list[Entry] = []
        emitted = set()

        def emit(parent_key: int) -> None:
            siblings = children_of.get(parent_key, [])
            siblings.sort(key=sort_key)
            for child_entry, child_idx in siblings:
                if child_idx in used:
                    continue
                emitted.add(child_idx)
                result.append(child_entry)
                if child_entry.is_dir():
                    emit(child_idx)

        emit(-1)

        # Append orphaned entries (e.g., from incomplete chunks)
        for i, entry in enumerate(self.entries):
            if i not in emitted and i not in used:
                result.append(entry)

        self.entries = result

    def compute_c4id(self) -> C4ID:
        """Compute the C4 ID of this manifest.

        Sorts entries into canonical order, formats each in canonical form,
        then computes the C4 ID of the resulting UTF-8 text.

        This matches the Go implementation: Canonicalize(), then Canonical(),
        then c4.Identify().

        A manifest holding a name the format forbids, at any depth, has no
        C4 ID: no conforming c4m text exists to hash. It gets the nil ID,
        the format's "unavailable", as in Go; validate() names the entry.
        """
        from .id import C4ID, DIGEST_SIZE, identify_bytes

        _refuse_fragment(self, "compute_c4id")
        if any(is_path_name(e.name) for e in self.entries):
            return C4ID(b"\x00" * DIGEST_SIZE)

        # Make a copy to avoid modifying the original
        canonical = self.copy()

        # Canonicalize: derive null directory sizes from children
        _propagate_metadata(canonical.entries)

        # Sort into canonical order
        canonical.sort_entries()

        # Build canonical text (top-level entries only, in canonical format)
        canonical_text = canonical._canonical_text()

        return identify_bytes(canonical_text.encode("utf-8"))

    def _canonical_text(self) -> str:
        """Generate canonical form text for C4 ID computation.

        Matches Go's Manifest.Canonical(): only top-level entries. A
        manifest holding a name the format forbids has no canonical text,
        and gives "", never text a reader would refuse.
        """
        if not self.entries or any(is_path_name(e.name) for e in self.entries):
            return ""

        # Find minimum depth
        min_depth = min(e.depth for e in self.entries)

        # Collect top-level entries
        top_level = [e for e in self.entries if e.depth == min_depth]

        # Sort: files before dirs, then natural sort
        from .naturalsort import natural_sort_key

        def sort_key(e: Entry) -> tuple[bool, list[object]]:
            return (e.is_dir(), natural_sort_key(e.name))

        top_level.sort(key=sort_key)

        # Write canonical form
        lines: list[str] = []
        for entry in top_level:
            lines.append(entry.canonical())
            lines.append("\n")
        return "".join(lines)

    def flat_entries(self) -> Iterator[tuple[str, Entry]]:
        """Iterate entries with their full reconstructed paths.

        Yields (path, entry) tuples where path is the full relative path
        from the manifest root. This is the natural way to walk a manifest
        in pipeline scripts:

            for path, entry in manifest.flat_entries():
                if entry.is_dir():
                    continue
                print(f"{path}: {entry.c4id}")

        Raises:
            ValueError: this manifest is a fragment (its ``base`` is set):
                its entries are a patch, not a tree, so they have no paths
                of their own. The base is named.
        """
        _refuse_fragment(self, "flat_entries")
        return self._flat_entries()

    def _flat_entries(self) -> Iterator[tuple[str, Entry]]:
        """flat_entries() without the fragment check, for callers that
        have made it."""
        path_stack: list[str] = []
        for entry in self.entries:
            while len(path_stack) > entry.depth:
                path_stack.pop()
            name = entry.name.rstrip("/")
            full_path = "/".join(path_stack + [name]) if path_stack else name
            if entry.is_dir():
                path_stack.append(name)
            yield full_path, entry

    def copy(self) -> Manifest:
        """Deep copy of this manifest."""
        from copy import deepcopy
        return deepcopy(self)


def _by_reference(m: Manifest) -> dict[str, C4ID | None]:
    """The folders *m* carries by reference, path -> stated C4 ID.

    A folder line with no children listed under it is carried by reference
    when its contents are unknown here: it has a C4 ID other than the empty
    listing's (its listing lives under that ID, in a store c4py doesn't
    read), or no ID and a size other than 0 (nobody listed it). A folder
    written as empty (the empty listing's ID, or no ID and size 0) is not.
    """
    out: dict[str, C4ID | None] = {}
    entries = m.entries
    for i, (path, entry) in enumerate(m._flat_entries()):
        if not entry.is_dir() or entry.is_sequence:
            continue
        if i + 1 < len(entries) and entries[i + 1].depth > entry.depth:
            continue  # its children are listed
        if entry.c4id is not None and str(entry.c4id) == _EMPTY_LISTING_ID:
            continue  # written as empty
        if entry.c4id is None and entry.size == 0:
            continue  # observed empty, no ID computed
        out[path] = entry.c4id
    return out


def _refuse_fragment(m: Manifest, what: str) -> None:
    """Refuse a fragment, naming its base.

    A c4m whose first line is a bare C4 ID is a fragment: a patch over a base
    kept elsewhere. It describes no tree by itself, so a function that would
    build a new Manifest from it, or compare it as a tree, refuses it rather
    than take the patch for the whole tree. ``apply_patch(base, fragment)``
    onto the state it names makes it whole. Through 1.0.27,
    ``filter``, ``merge`` and ``patch_diff`` dropped the base, and the result
    read as the section alone.
    """
    if m.base is not None:
        raise ValueError(
            f"unresolved external base {m.base}: {what} can't use a c4m that "
            "is a patch over a base; make it whole first (apply_patch onto "
            "the state it names)"
        )


def _one_line_folders(m: Manifest) -> list[tuple[str, Entry]]:
    """The folders of *m* whose C4 ID names a listing that isn't here: a
    C4 ID other than the empty listing's, and no children listed. Each with
    its path. As the Go reference's carriedByRef: unlike ``_by_reference``
    it leaves out a folder with no C4 ID.
    """
    out: list[tuple[str, Entry]] = []
    for i, (path, e) in enumerate(m._flat_entries()):
        if not e.is_dir() or e.c4id is None or e.c4id.is_nil():
            continue
        if i + 1 < len(m.entries) and m.entries[i + 1].depth > e.depth:
            continue  # its children are listed
        if str(e.c4id) != _EMPTY_LISTING_ID:
            out.append((path, e))
    return out


def _cant_look_inside(what: str, folders: dict[str, C4ID | None]) -> ValueError:
    """The refusal of an operation whose answer depends on what folders
    carried by reference hold, naming each by its full path."""
    lines = [
        f"  {path.rstrip('/')}/: {c4id if c4id is not None else 'no C4 ID, size unknown'}"
        for path, c4id in sorted(folders.items())
    ]
    return ValueError(
        f"{what} can't look inside {len(lines)} folder{'' if len(lines) == 1 else 's'} "
        "carried by reference (no children listed), and c4py reads no store for "
        "listings; give a description that lists their children (c4 cat -r):\n"
        + "\n".join(lines)
    )


def _refuse_one_line_folders(m: Manifest, what: str) -> None:
    """Refuse a manifest holding any folder by reference, for a function
    whose answer covers everything the manifest describes."""
    unseen = _one_line_folders(m)
    if unseen:
        raise _cant_look_inside(what, {p: e.c4id for p, e in unseen})


def _selects_all_in(pattern: str, folder: str) -> bool:
    """Whether a filter pattern matches every path under *folder*: it ends
    in ``*``, which matches any text, and matches as far as the folder's
    slash."""
    return pattern.endswith("*") and fnmatch(folder + "/", pattern)


def _may_reach_in(pattern: str, folder: str) -> bool:
    """Whether a filter pattern may match a path under *folder*, by its
    literal text before the first special character."""
    pattern, inside = os.path.normcase(pattern), os.path.normcase(folder + "/")  # as fnmatch
    n = next((i for i, ch in enumerate(pattern) if ch in "*?["), len(pattern))
    if n == len(pattern):  # one path exactly
        return pattern.startswith(inside) and pattern != inside
    literal = pattern[:n]
    return literal.startswith(inside) or inside.startswith(literal)


# The clock filter reads, once per call, for the time of the folders it
# changes. Tests set it.
def _filter_now() -> datetime:
    return datetime.now(timezone.utc)


def _derive_dirs(
    entries: list[Entry],
    dirs: list[tuple[int, object]],
    changed_time: Callable[[int], datetime],
) -> None:
    """Give each folder in dirs (an index into entries, with the C4 ID its
    line stated) the size and C4 ID derived from what entries hold under it:
    its C4 ID is that of its one-level listing, its size derived from its
    children. A folder whose derived C4 ID equals its stated one is unchanged
    and keeps its stated time, a null one included; any other takes
    changed_time(index), asked once the folder has its derived C4 ID. No time
    is derived from contents. It is the one derivation filter and merge
    share, as the Go reference's deriveDirs.
    """
    from .scanner import _compute_dir_id

    stated = dict(dirs)
    # Deepest first, so each listing is read with its children's final
    # lines; a folder's time doesn't enter its own C4 ID, only its
    # parent's, so it is set once its C4 ID is known.
    for i in sorted(stated, key=lambda j: -entries[j].depth):
        folder = entries[i]
        children = _get_directory_children(entries, folder, i)
        _compute_dir_id(entries, i, children)
        folder.size = NULL_SIZE
        folder.size = _calculate_directory_size(folder, children)
        if folder.c4id != stated[i]:
            folder.timestamp = changed_time(i)


def range_data_for(
    entries: list[Entry],
    *lists: dict[C4ID, object],
    skip: Callable[[Entry], bool] | None = None,
) -> dict[C4ID, object]:
    """The ID lists, taken from ``lists``, of the ranges among ``entries``.

    One per folded sequence whose list some input carries, and nothing else:
    a list no input carries stays absent, and none is invented. ``skip``,
    when given, leaves an entry out (a patch's removal lines name ranges the
    result does not hold). Lists are keyed by their own C4 ID, so the same
    key in two inputs is the same list. Every operation that writes a c4m
    from c4m inputs sets its output's range data with this, so the output
    carries the list of every range it holds and no list for a range it
    does not, as a directory's listing goes with the directory. Mirrors Go's
    ``rangeDataFor`` (``c4m/rangedata.go``, c4 #159). Ruled 2026-11-13 by the
    maintainer: "A frame id list is a part of the c4m format, and is the
    same thing as a subdirectory being referenced by it's ID on a parents
    directory line."
    """
    out: dict[C4ID, object] = {}
    for e in entries:
        if not e.is_sequence or e.c4id is None or e.c4id.is_nil():
            continue
        if skip is not None and skip(e):
            continue
        for lst in lists:
            if e.c4id in lst:
                out[e.c4id] = lst[e.c4id]
                break
    return out


def _propagate_metadata(entries: list[Entry]) -> None:
    """Resolve each null directory size from the directory's children.

    Processes deepest directories first (reverse order). A directory's
    timestamp is never touched: it is the directory's own modification
    time, never derived from its contents, so a null one stays null (the
    maintainer, 2026-11-24; c4 core #226). Through 1.0.26 a null directory
    timestamp was filled with the newest time among its children.
    """
    for i in range(len(entries) - 1, -1, -1):
        entry = entries[i]
        if not entry.is_dir() or entry.size >= 0:
            continue
        children = _get_directory_children(entries, entry, i)
        entry.size = _calculate_directory_size(entry, children)


def _get_directory_children(entries: list[Entry], dir_entry: Entry, dir_idx: int) -> list[Entry]:
    """Get direct children of a directory entry."""
    children: list[Entry] = []
    dir_depth = dir_entry.depth
    collecting = False
    for i, e in enumerate(entries):
        if i == dir_idx:
            collecting = True
            continue
        if collecting:
            if e.depth == dir_depth + 1:
                children.append(e)
            elif e.depth <= dir_depth:
                break
    return children


def _calculate_directory_size(dir_entry: Entry, children: list[Entry]) -> int:
    """Compute total size of direct children plus the byte length of the
    directory's own canonical c4m content.  Nil-infectious.

    A directory with no listed children is empty (size 0) only when its
    ID says so: an empty listing hashes to the empty-content ID. A
    childless directory with no ID is one nobody read (a directory the
    scan could not list, or a hand-written line): its size stays null,
    because 0 beside no ID would claim a known empty that nothing here
    knows. A childless directory with any other ID is collapsed: its
    listing lives under that ID, not here, so its size cannot be derived
    and stays null. Through 1.0.26 any childless directory gave 0, an
    invented value compute_c4id then hashed (childless-dir vector). A scan
    states 0 for a directory it listed as empty. Mirrors Go's
    propagateMetadata.
    """
    if not children:
        if dir_entry.c4id is not None and str(dir_entry.c4id) == _EMPTY_LISTING_ID:
            return 0
        return NULL_SIZE
    total = 0
    for e in children:
        if e.size < 0:
            return NULL_SIZE
        total += e.size
    total += _c4m_content_size(children)
    return total


def _c4m_content_size(children: list[Entry]) -> int:
    """Byte length of the canonical c4m text for one directory level.

    Each child's canonical line is encoded as UTF-8 and followed by a newline.
    This mirrors the Go reference ``c4mContentSize``.
    """
    n = 0
    for e in children:
        n += len(e.canonical().encode("utf-8")) + 1  # +1 for '\n'
    return n
