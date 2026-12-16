"""c4py.parse against the shared C4 ID parse vector.

A C4 ID is exactly 90 bytes, "c4" then 88 base-58 digits naming a number
below 2^512; anything else is not a C4 ID. Every case of
tests/vectors/id-parse-vector/cases.tsv (a byte-for-byte copy of the suite's
vector) is run: an ``ok`` case parses to its digest; a ``refuse`` case is
refused and the error names its kind (length, prefix, character N, range),
the checks being made in that order.

Through 1.0.27 c4py measured a str in characters, not bytes, and
named no kind.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from c4py import parse
from c4py.id import C4ID, _parse_to_digest

VECTOR = Path(__file__).parent / "vectors" / "id-parse-vector" / "cases.tsv"


def _cases() -> list[tuple[bytes, str]]:
    out = []
    for line in VECTOR.read_bytes().decode("ascii").split("\n"):
        if not line or line.startswith("#"):
            continue
        hexin, want = line.split("\t")
        out.append((bytes.fromhex(hexin), want))
    return out


CASES = _cases()


def test_the_vector_is_whole() -> None:
    assert len(CASES) == 117
    assert sum(1 for _, w in CASES if w.startswith("ok ")) == 43


def _inputs(raw: bytes) -> list[str | bytes]:
    forms: list[str | bytes] = [raw]
    try:
        forms.append(raw.decode("utf-8"))
    except UnicodeDecodeError:
        forms.append(raw.decode("utf-8", "surrogateescape"))
    return forms


@pytest.mark.parametrize("raw,want", CASES, ids=[f"{i}:{w[:16]}" for i, (_, w) in enumerate(CASES)])
def test_every_case(raw: bytes, want: str) -> None:
    for given in _inputs(raw):
        # The public parse takes text; the bytes form goes through the one
        # parser's internal entry, so the six cases that are not UTF-8 are
        # checked byte for byte too.
        read = parse if isinstance(given, str) else (lambda b: C4ID(_parse_to_digest(b)))
        if want.startswith("ok "):
            assert read(given).digest.hex() == want[3:]
            continue
        kind = want[len("refuse "):]
        with pytest.raises(ValueError) as exc:
            read(given)
        assert f"not a C4 ID: {kind}:" in str(exc.value), (given, str(exc.value))


# Every route that takes ID text reads it through the one parser: the
# decoder's entry ID field, its bare-ID line and its ID-list line, and the
# validator's validate_c4id_string. Each is run over the cases a c4m line can
# hold as one field (90 printable bytes opening "c4", no space).

LINE = "-rw-r--r-- 2026-01-01T00:00:00Z 1 a.txt "
FIELD_CASES = [
    (raw.decode("ascii"), want)
    for raw, want in CASES
    if len(raw) == 90 and raw[:2] == b"c4" and all(0x21 <= b < 0x7F for b in raw)
]
GOOD = next(t for t, w in FIELD_CASES if w.startswith("ok "))


def test_field_cases_cover_ok_character_and_range() -> None:
    kinds = {w.split()[1] if w.startswith("refuse") else "ok" for _, w in FIELD_CASES}
    assert {"ok", "character", "range"} <= kinds


@pytest.mark.parametrize("text,want", FIELD_CASES, ids=[w[:16] for _, w in FIELD_CASES])
def test_every_route_through_the_parser(text: str, want: str) -> None:
    from c4py import loads
    from c4py.validator import validate_c4id_string

    routes = {
        "entry ID field": lambda: loads(LINE + text + "\n").entries[0].c4id,
        "bare first line": lambda: loads(text + "\n" + LINE + GOOD + "\n").base,
        "ID list line": lambda: loads(LINE + GOOD + "\n" + GOOD + text + "\n"),
    }
    errs = validate_c4id_string(text)
    if want.startswith("ok "):
        assert errs == []
        assert routes["entry ID field"]().digest.hex() == want[3:]
        assert routes["bare first line"]().digest.hex() == want[3:]
        routes["ID list line"]()
        return
    kind = want[len("refuse "):]
    assert len(errs) == 1 and f"not a C4 ID: {kind}:" in errs[0], errs
    for name, run in routes.items():
        with pytest.raises(ValueError) as exc:
            run()
        assert f"not a C4 ID: {kind}:" in str(exc.value), (name, str(exc.value))


def test_the_largest_c4_id_is_the_encoders_and_the_range_edge() -> None:
    """The range check compares digits with the largest C4 ID's, so that
    constant must be what the encoder writes for 64 bytes of 0xff."""
    from c4py import C4ID
    from c4py.id import _MAX_C4ID

    top = (
        "c467rpwLCuS5DGA8KGZXKsVQ7dnPb9goRLoKfgGbLfQg9Wo"
        "LUgNY77E2jT11fem3coV9nAkguBACzrU1iyZM4B8roQ"
    )
    assert str(C4ID(b"\xff" * 64)) == top == _MAX_C4ID
    assert parse(top).digest == b"\xff" * 64
    with pytest.raises(ValueError, match="not a C4 ID: range:"):
        parse(top[:-1] + "R")  # the last digit raised by one: 2^512


def test_parse_refuses_bytes_naming_why() -> None:
    # parse takes the ID as text. Bytes were refused in 1.0.27 too, but only
    # by accident (the text "b'c4…'" failed the prefix check); now the
    # refusal says what to do.
    good = str(parse("c4" + "1" * 88))
    with pytest.raises(ValueError, match="parse takes the ID as text"):
        parse(good.encode())  # type: ignore[arg-type]
