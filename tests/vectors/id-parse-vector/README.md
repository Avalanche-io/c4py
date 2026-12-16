# The shared C4 ID parse vector (1.0.28)

`cases.tsv` is made by `gen.py` beside it (`python3 gen.py cases.tsv`); the
same file, byte for byte, is in core and every port of the suite (SHA-256
`fb6785104a60d1e860ca5e9945c662fa945dac3bdf4036dd0f5b0cb84c08517a`). Never
edit it by hand: change `gen.py`, regenerate, and copy both everywhere.

The rule (the maintainer's, 2026-12-16): a C4 ID is exactly 90 bytes, `c4`
then 88 base-58 digits, left-padded with `1`, naming a number below 2^512 (the
64-byte digest). Anything else is not a C4 ID and is refused.

Format: three `#` comment lines, then one case per line, tab-separated:

    <input bytes as hex>  <expected>

where `<expected>` is `ok <digest as 128 lowercase hex digits>` or
`refuse <kind>`, with `<kind>` one of `length`, `prefix`, `character <N>` (the
first byte, 0-based, outside the base-58 alphabet) or `range`. The checks are
made in that order, and a refusal names the first that fails.

`tests/test_id_parse_vector.py` runs every case through `c4py.parse`, given
the input bytes (and, where they are valid UTF-8, the same text as a str).
