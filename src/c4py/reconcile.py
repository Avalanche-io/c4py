"""Reconcile — make a directory match a manifest (like ``c4 patch``).

Given a manifest and a target directory, reconcile computes the operations
needed to bring the directory into the state described by the manifest, then
optionally executes them.

Content is pulled from a Store by C4 ID.  If the store is missing any
required objects the caller gets a clear list of what is absent so it can
be fetched before retrying.
"""

from __future__ import annotations

import os
import stat
import warnings
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from .decoder import load
from .entry import Entry, is_null_timestamp
from .id import C4ID, identify_file
from .manifest import _EMPTY_LISTING_ID, Manifest
from .store import Store, open_store


@dataclass
class ReconcileOp:
    """A single reconcile operation."""

    type: str  # "create", "remove", "update", "mkdir", "rmdir"
    path: str


@dataclass
class ReconcilePlan:
    """Dry-run result: the operations that *would* be performed."""

    operations: list[ReconcileOp] = field(default_factory=list)
    missing: list[C4ID] = field(default_factory=list)  # content needed but not in store
    # Files whose C4 ID the description leaves null: no content is named, so
    # an existing one is left as it is and a missing one is not created.
    skipped: list[str] = field(default_factory=list)


@dataclass
class ReconcileResult:
    """Result of an executed reconcile."""

    created: int = 0
    removed: int = 0
    updated: int = 0
    skipped: int = 0
    errors: list[str] = field(default_factory=list)
    # The files counted in skipped: their C4 ID is null, so each was left
    # as it is, or not created.
    skipped_paths: list[str] = field(default_factory=list)


# Type alias for the progress callback.
ProgressCallback = Callable[[str, str, int, int], None]


def reconcile(
    manifest_or_path: Manifest | str | Path,
    directory: str | Path,
    *,
    store: Store | None = None,
    dry_run: bool = False,
    progress: ProgressCallback | None = None,
) -> ReconcileResult | ReconcilePlan:
    """Make *directory* match *manifest_or_path*.

    Args:
        manifest_or_path: A loaded ``Manifest``, a c4m file path, or a c4m
            string path.
        directory: The target directory to reconcile.
        store: Content store to pull file data from.  When ``None`` the
            default store is discovered via ``open_store()``.
        dry_run: If ``True`` return a ``ReconcilePlan`` without touching
            the filesystem.
        progress: Optional callback ``(op_type, path, index, total)`` invoked
            for every operation.

    Returns:
        ``ReconcilePlan`` when *dry_run* is True, ``ReconcileResult`` otherwise.
    """
    manifest = _resolve_manifest(manifest_or_path)
    directory = Path(directory)

    if store is None:
        store = open_store()

    # Build the plan. Planning reads the folder and the store and changes
    # nothing.
    plan, skipped = _build_plan(manifest, directory, store)
    plan.skipped = skipped

    # One rule, checked once, before the first change: reconcile removes a
    # file only when the description, read in full, says the folder that
    # holds it is complete. Anything it can't read in full stops the run.
    # A dry run is held to the same rule for what the description says,
    # and still returns plan.missing for content to fetch (see
    # _refuse_incomplete).
    _refuse_incomplete(manifest, plan, missing_content=not dry_run)

    # Files with a null C4 ID name no content: left as they are, none
    # created, and named in one warning (see _warn_skipped).
    _warn_skipped(skipped, directory)

    if dry_run:
        return plan

    # Execute.
    result = _execute_plan(plan, directory, store, manifest, progress)
    result.skipped = len(skipped)
    result.skipped_paths = skipped
    return result


# How many skipped paths the warning names; the count gives the rest.
_SHOWN = 5


def _warn_skipped(paths: list[str], directory: Path) -> None:
    """Name the files left as they are because their C4 ID is null.

    One UserWarning, worded as the Go reference's narration: the count, the
    first five paths, and how many more. A caller can see, filter or raise it
    with the standard ``warnings`` module. Through 1.0.26 an existing such
    file counted as updated, a missing one was created empty, and none was
    named.
    """
    if not paths:
        return
    if len(paths) == 1:
        message = f"skipped: {directory}/: 1 entry with a null C4 ID, left as it is: {paths[0]}"
    else:
        more = len(paths) - _SHOWN
        message = (
            f"skipped: {directory}/: {len(paths)} entries with a null C4 ID, left as they are: "
            + ", ".join(paths[:_SHOWN])
            + (f", and {more} more" if more > 0 else "")
        )
    warnings.warn(message, UserWarning, stacklevel=3)


# ------------------------------------------------------------------
# Internal helpers
# ------------------------------------------------------------------


def _resolve_manifest(manifest_or_path: Manifest | str | Path) -> Manifest:
    if isinstance(manifest_or_path, Manifest):
        return manifest_or_path
    return load(str(manifest_or_path))


def _refuse_incomplete(manifest: Manifest, plan: ReconcilePlan, *, missing_content: bool) -> None:
    """Raise ValueError, before anything is touched, if the description can't
    be read in full: reconcile removes a file only when the description, read
    in full, says the folder that holds it is complete.

    It refuses, naming what it refused:

    - **a base:** a c4m whose first line names an external base holds a patch
      over a tree kept elsewhere, and c4py reads no store for it. Through
      1.0.26 its entries were taken for the whole tree, and every file only
      the base holds was removed;
    - **a folder carried by reference:** a folder line with a C4 ID and no
      children listed (its listing lives under that ID), or with no ID and an
      unknown size (nobody listed it). Through 1.0.26 it read as empty, and
      every file in it was removed. A folder written as empty (the empty
      listing's ID, or no ID and size 0) is complete, and reconciles;
    - **a folded range:** one line standing for numbered frames, which c4py
      can't expand into files. Without the check the range line was written
      as one file holding the ID list's bytes;
    - **a name given twice, as a file and as a folder** in one folder (a
      chain can write both). One path can't be both; reconcile would have
      to drop one of them, and the plan meant to create the file after the
      folder's removal never removes a folder the description keeps;
    - **missing content** (when *missing_content*, i.e. not a dry run): a
      file to create or update whose content the store doesn't hold, each by
      C4 ID and path. Through 1.0.26 the plan recorded it, execution ran
      every removal anyway, and the result said no error. A dry run returns
      the plan with ``plan.missing`` so the caller can fetch what's absent.

    Every problem found is named in one error.
    """
    problems: list[str] = []
    if manifest.base is not None:
        problems.append(
            f"unresolved external base {manifest.base}: this c4m is a patch over "
            "a base c4py reads from no store"
        )
    entries = manifest.entries
    folded: list[str] = []
    by_reference: list[str] = []
    for i, (path, entry) in enumerate(manifest.flat_entries()):
        if entry.is_sequence:
            folded.append(path)
            continue
        if not entry.is_dir():
            continue
        listed = i + 1 < len(entries) and entries[i + 1].depth > entry.depth
        if listed:
            continue
        if entry.c4id is not None and str(entry.c4id) == _EMPTY_LISTING_ID:
            continue  # written as empty
        if entry.c4id is None and entry.size == 0:
            continue  # observed empty, no ID computed
        ident = str(entry.c4id) if entry.c4id is not None else "no C4 ID, size unknown"
        by_reference.append(f"  {path}: {ident}")
    files = {p for p, e in manifest.flat_entries() if not e.is_dir()}
    both = sorted(p for p, e in manifest.flat_entries() if e.is_dir() and p in files)
    if both:
        problems.append(
            f"{len(both)} {'name is' if len(both) == 1 else 'names are'} given both as a file "
            "and as a folder: " + ", ".join(both)
        )
    if folded:
        problems.append(
            "this version of c4py can't write a folded range back to files; "
            "use a description made without folding (c4 id without -S). "
            "Folded ranges: " + ", ".join(folded)
        )
    if by_reference:
        problems.append(
            f"{len(by_reference)} folders with no children listed, whose contents "
            "c4py can't read:\n" + "\n".join(by_reference)
        )
    if missing_content and plan.missing:
        missing = set(plan.missing)
        lines = [
            f"  {rel}: {entry.c4id}"
            for rel, entry in manifest.flat_entries()
            if not entry.is_dir() and entry.c4id in missing
        ]
        problems.append(f"missing content for {len(lines)} entries:\n" + "\n".join(lines))
    if problems:
        raise ValueError("nothing was written or removed: " + "\n".join(problems))


def _build_plan(
    manifest: Manifest, directory: Path, store: Store
) -> tuple[ReconcilePlan, list[str]]:
    """Compare manifest against *directory* and produce a ``ReconcilePlan``."""
    plan = ReconcilePlan()

    # Collect desired state from manifest (full relative paths).
    desired_files: dict[str, C4ID | None] = {}
    desired_dirs: set[str] = set()

    for rel_path, entry in manifest.flat_entries():
        if entry.is_dir():
            desired_dirs.add(rel_path)
        else:
            desired_files[rel_path] = entry.c4id

    # Collect existing state on disk.
    existing_files: set[str] = set()
    existing_dirs: set[str] = set()
    if directory.is_dir():
        for dirpath_str, dirnames, filenames in os.walk(str(directory)):
            dirpath = Path(dirpath_str)
            try:
                rel = dirpath.relative_to(directory)
            except ValueError:
                continue
            if str(rel) != ".":
                existing_dirs.add(str(rel))
            for fname in filenames:
                existing_files.add(str(rel / fname) if str(rel) != "." else fname)

    # A name that changes kind. A non-folder is removed just before a folder
    # is made at its path, and a file is created just after the emptied
    # folder at its path is removed. Nothing else moves. Through 1.0.26 every
    # mkdir came before every removal and every create before every rmdir,
    # so one run removed the old kind, failed to make the new one, and left
    # the name in neither state.
    file_to_dir = desired_dirs & existing_files
    dir_to_file = set(desired_files) & existing_dirs
    after_rmdir: dict[str, ReconcileOp] = {}

    # 1. Directories to create (parents before children — sorted order gives us that).
    for d in sorted(desired_dirs):
        if d not in existing_dirs:
            if d in file_to_dir:
                plan.operations.append(ReconcileOp(type="remove", path=d))
            plan.operations.append(ReconcileOp(type="mkdir", path=d))

    # 2. Files to create or update. A file already holding its content needs
    # nothing from the store, so it is checked first: missing lists only
    # content a create or update would have to read. Through 1.0.26 a file
    # already in place counted as missing whenever the store lacked it.
    skipped: list[str] = []
    for rel_path, c4id in desired_files.items():
        # A null C4 ID names no content: nothing to write, as in the Go
        # reference. The file is left as it is, or not created, and named.
        if c4id is None:
            skipped.append(rel_path)
            continue

        if rel_path in existing_files:
            full = directory / rel_path
            if full.is_file() and identify_file(str(full)) == c4id:
                continue  # already up to date

        if c4id is not None and not store.has(c4id):
            plan.missing.append(c4id)
            continue

        if rel_path in dir_to_file:
            after_rmdir[rel_path] = ReconcileOp(type="create", path=rel_path)
        elif rel_path not in existing_files:
            plan.operations.append(ReconcileOp(type="create", path=rel_path))
        else:
            plan.operations.append(ReconcileOp(type="update", path=rel_path))

    # 3. Extra files to remove (present on disk but absent from manifest).
    for rel_path in sorted(existing_files):
        if rel_path not in desired_files and rel_path not in file_to_dir:
            plan.operations.append(ReconcileOp(type="remove", path=rel_path))

    # 4. Extra directories to remove (deepest first).
    for d in sorted(existing_dirs, key=lambda p: p.count("/"), reverse=True):
        if d not in desired_dirs:
            plan.operations.append(ReconcileOp(type="rmdir", path=d))
            if d in after_rmdir:
                plan.operations.append(after_rmdir[d])

    return plan, sorted(skipped)


def _execute_plan(
    plan: ReconcilePlan,
    directory: Path,
    store: Store,
    manifest: Manifest,
    progress: ProgressCallback | None,
) -> ReconcileResult:
    result = ReconcileResult()
    total = len(plan.operations)

    # Pre-build metadata lookup from manifest (path -> entry).
    meta: dict[str, Entry] = {}
    for rel_path, entry in manifest.flat_entries():
        meta[rel_path] = entry

    # Directories this reconcile made. Their modes are applied after every
    # child is written (see the pass below the loop).
    made: set[str] = set()

    for idx, op in enumerate(plan.operations):
        if progress is not None:
            progress(op.type, op.path, idx, total)

        full = directory / op.path

        try:
            if op.type == "mkdir":
                if not full.is_dir():
                    made.add(op.path)
                full.mkdir(parents=True, exist_ok=True)
                result.created += 1

            elif op.type == "create":
                full.parent.mkdir(parents=True, exist_ok=True)
                create_entry = meta.get(op.path)
                if create_entry is not None and create_entry.c4id is not None:
                    _write_from_store(full, create_entry.c4id, store)
                    _apply_file_meta(full, create_entry, fresh=True)
                else:
                    full.touch()
                result.created += 1

            elif op.type == "update":
                update_entry = meta.get(op.path)
                if update_entry is not None and update_entry.c4id is not None:
                    _write_from_store(full, update_entry.c4id, store)
                    _apply_file_meta(full, update_entry, fresh=True)
                result.updated += 1

            elif op.type == "remove":
                if full.is_file() or full.is_symlink():
                    full.unlink()
                result.removed += 1

            elif op.type == "rmdir":
                if full.is_dir():
                    _rmdir_safe(full)
                result.removed += 1

        except Exception as exc:  # noqa: BLE001
            result.errors.append(f"{op.type} {op.path}: {exc}")

    # Directory metadata, after every child is written, deepest first: a
    # folder's time and mode are set before its parent's, so a parent whose
    # recorded mode has no owner write or search (dr-xr-xr-x, d---------)
    # never blocks what lies under it. Time goes before mode, so the utime is
    # not refused by the mode the folder is about to get. Through 1.0.26 a
    # made folder took its mode as soon as it was made, so the files and
    # folders under a dr-xr-xr-x or d--------- folder could not be written,
    # and the failures came back only in the returned errors.
    dirs = [(p, e) for p, e in manifest.flat_entries() if e.is_dir()]
    for rel_path, entry in sorted(dirs, key=lambda t: t[0].count("/"), reverse=True):
        full = directory / rel_path
        if not full.is_dir():
            continue
        if not is_null_timestamp(entry.timestamp):
            epoch = _truncate_to_seconds(entry.timestamp)
        elif rel_path in made:
            # A folder this reconcile made from a null timestamp gets the
            # epoch, which scans back as null; an existing one keeps its time
            # (core dfd6e12).
            epoch = 0.0
        else:
            epoch = None
        if epoch is not None:
            try:
                os.utime(str(full), (epoch, epoch))
            except OSError:
                pass
        if rel_path in made:
            _apply_dir_meta(full, entry)

    return result


def _write_from_store(dest: Path, c4id: C4ID, store: Store) -> None:
    """Write content from store to *dest* atomically-ish."""
    reader = store.get(c4id)
    try:
        with open(dest, "wb") as f:
            while True:
                chunk = reader.read(65536)
                if not chunk:
                    break
                f.write(chunk)
    finally:
        reader.close()


def _apply_file_meta(path: Path, entry: Entry, *, fresh: bool) -> None:
    """Set permissions and timestamps on a file.

    *fresh* says this reconcile wrote the file's content (a create, or an
    overwrite of different content, as core's apply treats both). A null
    timestamp then becomes the epoch, which scans back as null, so the tree
    reads back at the description's ID; through 1.0.26 it was left at the
    time of writing. On a path that already exists a null never overwrites
    (core's reconcile/apply.go setMetadata, dfd6e12).
    """
    if entry.mode != 0:
        # Extract permission bits only (mask out file-type bits).
        perms = stat.S_IMODE(entry.mode)
        try:
            os.chmod(str(path), perms)
        except OSError:
            pass

    if not is_null_timestamp(entry.timestamp):
        epoch = _truncate_to_seconds(entry.timestamp)
    elif fresh:
        epoch = 0.0
    else:
        return
    try:
        os.utime(str(path), (epoch, epoch))
    except OSError:
        pass


def _apply_dir_meta(path: Path, entry: Entry) -> None:
    """Set permissions on a directory this reconcile made, after its children."""
    if entry.mode != 0:
        perms = stat.S_IMODE(entry.mode)
        try:
            os.chmod(str(path), perms)
        except OSError:
            pass


def _truncate_to_seconds(ts: datetime) -> float:
    """Truncate a datetime to whole seconds (c4m precision)."""
    epoch = ts.timestamp()
    return float(int(epoch))


def _rmdir_safe(path: Path) -> None:
    """Remove a directory only if it is empty."""
    try:
        path.rmdir()
    except OSError:
        pass
