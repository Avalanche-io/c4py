"""The shared chain-base conformance vector (a chain over an external base).

``tests/vectors/chain-base-vector/`` is a byte-identical copy of
``c4m/testdata/chain-base-vector/`` in the Go reference repo (see its
README.md). c4py has no store-backed resolver, so it is held to the rows of
the contract that need none:

- a plain decoder (``loads``) gives ``d1.c4m``'s one section with its base
  named, and refuses ``chain2.c4m``, naming the base;
- the readers that read no store and return or act on a state
  (``verify_tree``, ``pool``, the ``diff`` and ``verify`` commands) refuse
  both, naming the base. (``reconcile`` and ``Workspace.checkout``:
  ``test_reconcile_refusals.py``.)

Through 1.0.26 ``loads`` folded ``chain2.c4m``'s two sections into one and
returned them without the base's ``in.txt``, with no error.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from c4py.__main__ import main
from c4py.decoder import load, loads
from c4py.pool import pool
from c4py.store import FSStore
from c4py.verify import verify_tree

VECTOR = Path(__file__).parent / "vectors" / "chain-base-vector"
BASE_ID = (VECTOR / "base-id.txt").read_text().strip()


def test_loads_gives_one_section_with_its_base():
    m = loads((VECTOR / "d1.c4m").read_text())
    assert str(m.base) == BASE_ID
    assert [e.name for e in m.entries] == ["a.txt"]


def test_loads_refuses_two_sections_over_a_base():
    with pytest.raises(ValueError) as exc:
        loads((VECTOR / "chain2.c4m").read_text())
    assert BASE_ID in str(exc.value)
    with pytest.raises(ValueError):
        load(str(VECTOR / "chain2.c4m"))


def test_a_chain_without_a_base_still_resolves():
    # The vector's base and its first section, as one plain chain: no base
    # named, so the decoder applies the section to the base as before.
    text = (VECTOR / "base.c4m").read_text() + (VECTOR / "d1.c4m").read_text()
    m = loads(text)
    assert m.base is None
    assert sorted(e.name for e in m.entries) == ["a.txt", "in.txt"]


@pytest.mark.parametrize("name", ["d1.c4m", "chain2.c4m"])
def test_verify_tree_refuses_a_based_c4m(tmp_path, name):
    with pytest.raises(ValueError) as exc:
        verify_tree(str(VECTOR / name), tmp_path)
    assert BASE_ID in str(exc.value)


@pytest.mark.parametrize("name", ["d1.c4m", "chain2.c4m"])
def test_pool_refuses_a_based_c4m(tmp_path, name):
    with pytest.raises(ValueError) as exc:
        pool(str(VECTOR / name), tmp_path / "bundle", store=FSStore(tmp_path / "store"))
    assert BASE_ID in str(exc.value)
    assert not (tmp_path / "bundle").exists() or not any((tmp_path / "bundle").iterdir())


@pytest.mark.parametrize("name", ["d1.c4m", "chain2.c4m"])
@pytest.mark.parametrize("cmd", ["diff", "verify"])
def test_cli_refuses_a_based_c4m(tmp_path, capsys, name, cmd):
    plain = tmp_path / "plain.c4m"
    plain.write_bytes((VECTOR / "base.c4m").read_bytes())
    if cmd == "diff":
        args = ["diff", str(VECTOR / name), str(plain)]
    else:
        args = ["verify", str(VECTOR / name), str(tmp_path)]
    rc = main(args)
    err = capsys.readouterr().err
    assert rc == 1
    assert BASE_ID in err
