"""load(PATH) refuses a c4m holding CR, as loads() and the c4 CLI do.

A c4m is LF-only: the c4 CLI refuses any CR ("line N: CR (0x0D) not
allowed"), and loads() always has. Through the 1.0.28 gate load(path) read
the file in universal-newline mode, which turned CRLF into LF before the
decoder saw it, so every CRLF file, and one with a line holding only CR,
was read. dump(path) wrote in text mode, which writes CRLF on Windows.

The files here are written by the test, byte for byte, so it runs alike on
every platform.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from c4py import dump, dumps, load, loads, patch_diff, scan

T = 1767225600  # 2026-01-01T00:00:00Z


def _tree(folder: Path, files: dict[str, bytes]) -> Path:
    for rel, data in files.items():
        p = folder / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    for p in sorted(folder.rglob("*"), key=lambda q: -len(q.parts)):
        os.utime(p, (T, T))
    os.utime(folder, (T, T))
    return folder


@pytest.fixture()
def texts(tmp_path: Path) -> dict[str, str]:
    a = scan(_tree(tmp_path / "A", {"one.txt": b"a", "sub/s.txt": b"s"}))
    b = scan(_tree(tmp_path / "B", {"one.txt": b"b", "sub/s.txt": b"s"}))
    return {"whole": dumps(a), "fragment": patch_diff(a, b)}


def _forms(text: str) -> dict[str, tuple[bytes, int]]:
    lines = text.count("\n")
    return {
        "CRLF": (text.replace("\n", "\r\n").encode(), 1),
        "a line holding only CR": (text.replace("\n", "\n\r\n", 1).encode(), 2),
        "CR on the last line only": ((text[:-1] + "\r\n").encode(), lines),
    }


@pytest.mark.parametrize("name", ["whole", "fragment"])
@pytest.mark.parametrize("form", ["CRLF", "a line holding only CR", "CR on the last line only"])
def test_load_of_a_file_holding_cr_is_refused_naming_the_line(
    tmp_path: Path, texts: dict[str, str], name: str, form: str
) -> None:
    data, line = _forms(texts[name])[form]
    path = tmp_path / "cr.c4m"
    path.write_bytes(data)
    with pytest.raises(ValueError, match=rf"line {line}: CR \(0x0D\) not allowed"):
        load(str(path))
    # loads() of the same text says the same
    with pytest.raises(ValueError, match=rf"line {line}: CR \(0x0D\) not allowed"):
        loads(data.decode())


@pytest.mark.parametrize("name", ["whole", "fragment"])
def test_load_of_an_lf_file_still_reads(tmp_path: Path, texts: dict[str, str], name: str) -> None:
    path = tmp_path / "lf.c4m"
    path.write_bytes(texts[name].encode())
    assert dumps(load(str(path))) == texts[name]


@pytest.mark.parametrize("pretty", [False, True])
def test_dump_writes_lf_only(tmp_path: Path, texts: dict[str, str], pretty: bool) -> None:
    path = tmp_path / "out.c4m"
    dump(loads(texts["whole"]), str(path), pretty=pretty)
    assert b"\r" not in path.read_bytes()


# Every reader that takes a c4m by path reaches the decoder through load(),
# so each refuses a file holding CR the same way. One fixed and another left
# would be the same fault again; each is run here.


def _readers(tmp_path: Path):
    import subprocess
    import sys

    from c4py import Workspace, pool, reconcile, verify_tree
    from c4py.store import FSStore

    store = FSStore(tmp_path / "store")
    target = tmp_path / "target"
    target.mkdir(exist_ok=True)

    def cli_diff(p: Path) -> None:
        env = dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path))
        r = subprocess.run(
            [sys.executable, "-m", "c4py", "diff", str(p), str(p)],
            capture_output=True, text=True, env=env,
        )
        if r.returncode != 0:
            raise ValueError(r.stderr)

    return {
        "reconcile(path)": lambda p: reconcile(str(p), target, store=store),
        "Workspace.checkout(path)": lambda p: Workspace(target, store=store).checkout(str(p)),
        "verify_tree(path)": lambda p: verify_tree(str(p), target),
        "pool(path)": lambda p: pool(str(p), tmp_path / "bundle", store=store),
        "python -m c4py diff": cli_diff,
    }


READER_NAMES = [
    "reconcile(path)", "Workspace.checkout(path)", "verify_tree(path)",
    "pool(path)", "python -m c4py diff",
]


@pytest.mark.parametrize("reader", READER_NAMES)
@pytest.mark.parametrize("form", ["CRLF", "a line holding only CR", "CR on the last line only"])
def test_every_reader_by_path_refuses_cr(
    tmp_path: Path, texts: dict[str, str], reader: str, form: str
) -> None:
    data, line = _forms(texts["whole"])[form]
    path = tmp_path / "cr.c4m"
    path.write_bytes(data)
    with pytest.raises(ValueError, match=rf"line {line}: CR \(0x0D\) not allowed"):
        _readers(tmp_path)[reader](path)


def test_a_workspace_never_takes_a_persisted_c4m_holding_cr(
    tmp_path: Path, texts: dict[str, str]
) -> None:
    """Workspace reads its persisted c4m when it opens, and (as for any file
    it can't read) keeps no checked-out c4m rather than raising."""
    from c4py import Workspace
    from c4py.store import FSStore

    ws_dir = tmp_path / "ws"
    ws_dir.mkdir()
    (ws_dir / ".c4-workspace-manifest.c4m").write_bytes(_forms(texts["whole"])["CRLF"][0])
    assert Workspace(ws_dir, store=FSStore(tmp_path / "store")).current is None
