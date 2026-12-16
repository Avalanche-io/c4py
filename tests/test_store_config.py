"""The store a config file names, read as the c4 CLI reads it.

In ~/.c4/config a store is an absolute path, a path under ``~/`` (``~``
alone is the home folder) or an ``s3://`` address. Any other value is
refused, naming the rule: through 1.0.27 c4py opened a relative value
relative to wherever the program ran (``rel/x``), took ``~user/x`` that
names no user as a relative folder, and opened ``s3://b/c`` as a local
folder ``s3:/b/c``. c4py opens one store, so a config with several store
lines (the CLI opens them as one store made of several) is refused, naming
them; through 1.0.27 the first was taken silently. A line is ``store =
VALUE`` or ``store VALUE``, as the CLI reads it; through 1.0.27 c4py read
only the first form.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from c4py.store import open_store

RULE = "a store in the config file is an absolute path, a path under ~/, or an s3:// address"


@pytest.fixture
def config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    home = tmp_path / "home"
    home.mkdir()
    run = tmp_path / "run"
    run.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.delenv("C4_STORE", raising=False)
    monkeypatch.chdir(run)
    path = tmp_path / "config"
    monkeypatch.setattr("c4py.store.CONFIG_FILE", path)

    def write(text: str) -> Path:
        path.write_text(text)
        return home

    return write


def test_an_absolute_path(config, tmp_path: Path) -> None:
    config(f"store = {tmp_path / 'abs'}\n")
    assert open_store().root == tmp_path / "abs"


@pytest.mark.parametrize("value,under", [("~/s", "s"), ("~", "")])
def test_home_forms(config, value: str, under: str) -> None:
    home = config(f"store = {value}\n")
    assert open_store().root == (home / under if under else home)


@pytest.mark.parametrize("value", ["rel/x", "./x", "x", "~nosuchuser-c4py/x"])
def test_any_other_relative_value_is_refused(config, value: str) -> None:
    config(f"store = {value}\n")
    with pytest.raises(ValueError) as exc:
        open_store()
    assert RULE in str(exc.value)
    assert value in str(exc.value)


def test_an_s3_store_is_refused_not_opened_as_a_folder(config) -> None:
    config("store = s3://b/c\n")
    with pytest.raises(NotImplementedError, match="S3"):
        open_store()


def test_several_store_lines_are_refused_naming_them(config, tmp_path: Path) -> None:
    a, b = tmp_path / "a", tmp_path / "b"
    config(f"store = {a}\nstore = {b}\n")
    with pytest.raises(ValueError) as exc:
        open_store()
    text = str(exc.value)
    assert "c4py opens one store" in text and str(a) in text and str(b) in text


def test_store_value_without_equals_is_read(config, tmp_path: Path) -> None:
    config(f"# comment\n\nstore {tmp_path / 'sp'}\n")
    assert open_store().root == tmp_path / "sp"
