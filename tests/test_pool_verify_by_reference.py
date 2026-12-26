"""pool and verify_tree refuse a c4m that gives a folder as one line.

Such a line has the folder's C4 ID and nothing listed under it, so what the
folder holds can't be seen. Through 1.0.28 pool left its files out of the
bundle and counted none missing, and verify_tree passed a directory with the
whole folder gone.
"""

from __future__ import annotations

import shutil
from copy import deepcopy
from pathlib import Path

import pytest

from c4py import dump, pool, scan, verify_tree
from c4py.__main__ import main
from c4py.manifest import Manifest
from c4py.store import FSStore


@pytest.fixture
def tree(tmp_path: Path) -> dict:
    root = tmp_path / "t"
    (root / "a" / "sub").mkdir(parents=True)
    (root / "empty").mkdir()
    (root / "top.txt").write_text("top")
    (root / "a" / "sub" / "s.txt").write_text("s")
    store = FSStore(tmp_path / "store")
    whole = scan(root, store=store)
    one = Manifest(entries=[
        deepcopy(e) for p, e in whole.flat_entries() if not p.startswith("a/sub/")
    ])
    dump(one, str(tmp_path / "one.c4m"))
    return {"root": root, "store": store, "whole": whole, "one": one,
            "path": tmp_path / "one.c4m", "out": tmp_path / "out"}


@pytest.mark.parametrize("form", ["one", "path"])
def test_pool_refuses_and_writes_nothing(tree, form):
    with pytest.raises(ValueError, match="pool can't look inside 1 folder") as exc:
        pool(tree[form], tree["out"], store=tree["store"])
    assert "\n  a/sub/: c4" in str(exc.value)
    assert not tree["out"].exists()


@pytest.mark.parametrize("form", ["one", "path"])
@pytest.mark.parametrize("gone", [True, False])
def test_verify_refuses(tree, form, gone):
    if gone:
        shutil.rmtree(tree["root"] / "a" / "sub")
    with pytest.raises(ValueError, match="verify can't look inside 1 folder") as exc:
        verify_tree(tree[form], tree["root"])
    assert "\n  a/sub/: c4" in str(exc.value)


def test_the_verify_command_reports_the_refusal(tree, capsys):
    assert main(["verify", str(tree["path"]), str(tree["root"])]) == 1
    out = capsys.readouterr()
    assert out.out == "" and "\n  a/sub/: c4" in out.err


def test_a_listed_tree_with_an_empty_folder_still_works(tree):
    assert pool(tree["whole"], tree["out"], store=tree["store"]).copied == 2
    assert verify_tree(tree["whole"], tree["root"]).is_ok
