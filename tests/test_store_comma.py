"""A comma in C4_STORE is refused.

The `c4` CLI reads a comma-separated C4_STORE as several stores; c4py opens
one store. Through 1.0.26 c4py took the whole string as one path: with
C4_STORE=A,B it created a folder named "A,B" and wrote content there, a
store no other tool reads, and found nothing held in A or B. Now
open_store() refuses such a value, naming the two ways out, and creates
nothing. An explicit path and a config file's store line stay literal, as
the `c4` CLI reads a config line: a folder really named "A,B" is still
reachable that way.
"""

from __future__ import annotations

import io
import os

import pytest

from c4py.store import FSStore, open_store


@pytest.fixture
def in_tmp(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("c4py.store.CONFIG_FILE", tmp_path / "no-config")
    return tmp_path


def test_a_comma_in_c4_store_is_refused_and_nothing_is_created(in_tmp, monkeypatch):
    (in_tmp / "A").mkdir()
    (in_tmp / "B").mkdir()
    monkeypatch.setenv("C4_STORE", "A,B")
    with pytest.raises(ValueError) as e:
        open_store()
    msg = str(e.value)
    assert "comma" in msg and "C4_STORE" in msg
    assert "open_store(path)" in msg and "one path" in msg
    assert not (in_tmp / "A,B").exists(), "a folder named A,B was created"
    assert sorted(os.listdir(in_tmp)) == ["A", "B"]


def test_one_path_in_c4_store_works_as_before(in_tmp, monkeypatch):
    monkeypatch.setenv("C4_STORE", str(in_tmp / "A"))
    s = open_store()
    assert isinstance(s, FSStore)
    i = s.put(io.BytesIO(b"one\n"))
    assert s.has(i)


def test_an_explicit_path_holding_a_comma_stays_literal(in_tmp, monkeypatch):
    monkeypatch.setenv("C4_STORE", "A,B")  # ignored: the argument wins
    s = open_store(in_tmp / "A,B")
    i = s.put(io.BytesIO(b"held\n"))
    assert s.has(i)
    assert (in_tmp / "A,B").is_dir()


def test_a_config_store_line_holding_a_comma_stays_literal(in_tmp, monkeypatch):
    monkeypatch.delenv("C4_STORE", raising=False)
    config = in_tmp / "config"
    config.write_text(f"store = {in_tmp / 'A,B'}\n")
    monkeypatch.setattr("c4py.store.CONFIG_FILE", config)
    s = open_store()
    i = s.put(io.BytesIO(b"held\n"))
    assert s.has(i)
    assert (in_tmp / "A,B").is_dir()
