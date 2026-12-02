"""Replace identifiers in a75 captures with stable placeholders.

Run ``python -m tools.a75_capture.anonymize PATH...`` to rewrite every JSON file under the
given paths in place. All files share one placeholder table, so a value that appears in two
files gets the same placeholder in both. A second run changes nothing.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from enum import StrEnum
import json
import os
from pathlib import Path
import re
import sys
from typing import Any


class Kind(StrEnum):
    DUID = "DUID"
    DID = "DID"
    LOCAL_KEY = "LOCAL_KEY"
    MAC = "MAC"
    IP = "IP"
    SSID = "SSID"
    TOKEN = "TOKEN"
    SERIAL = "SERIAL"


FIELD_KINDS: dict[str, Kind] = {
    "duid": Kind.DUID,
    "did": Kind.DID,
    "localkey": Kind.LOCAL_KEY,
    "local_key": Kind.LOCAL_KEY,
    "mac": Kind.MAC,
    "bssid": Kind.MAC,
    "ip": Kind.IP,
    "ssid": Kind.SSID,
    "token": Kind.TOKEN,
    "pwd": Kind.TOKEN,
    "password": Kind.TOKEN,
    "sn": Kind.SERIAL,
    "serial_number": Kind.SERIAL,
}

IPV4 = re.compile(r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])")
MAC = re.compile(r"(?<![0-9A-Fa-f:-])(?:[0-9A-Fa-f]{2}[:-]){5}[0-9A-Fa-f]{2}(?![0-9A-Fa-f:-])")
PATTERN_KINDS = ((Kind.IP, IPV4), (Kind.MAC, MAC))

# Placeholders keep the shape consumers parse: documentation-range IPs (RFC 5737) and
# locally administered MACs.
_PLACEHOLDER_FORMS: dict[Kind, tuple[str, re.Pattern[str]]] = {
    Kind.IP: ("192.0.2.{n}", re.compile(r"192\.0\.2\.(\d+)")),
    Kind.MAC: ("02:00:00:00:00:{n:02X}", re.compile(r"02:00:00:00:00:([0-9A-F]{2})")),
}

# A secret this short could match inside unrelated text, so it is replaced only where it is
# a whole value.
_MIN_SUBSTRING_SECRET = 8

# Map uploads are kept byte for byte.
OPAQUE_FIELDS = frozenset({"map_base64"})


def _form(kind: Kind) -> tuple[str, re.Pattern[str]]:
    return _PLACEHOLDER_FORMS.get(kind, (f"{kind.value}_{{n}}", re.compile(rf"{kind.value}_(\d+)")))


def placeholder_index(kind: Kind, value: str) -> int | None:
    _, pattern = _form(kind)
    match = pattern.fullmatch(value)
    if match is None:
        return None
    return int(match.group(1), 16 if kind is Kind.MAC else 10)


def is_placeholder(value: str) -> bool:
    return any(placeholder_index(kind, value) is not None for kind in Kind)


class PlaceholderTable:
    """Maps each real value to one placeholder, numbered after any placeholder already present."""

    def __init__(self) -> None:
        self._by_value: dict[str, str] = {}
        self._next: dict[Kind, int] = {kind: 1 for kind in Kind}

    def reserve(self, value: str) -> None:
        for kind in Kind:
            index = placeholder_index(kind, value)
            if index is not None:
                self._next[kind] = max(self._next[kind], index + 1)

    def add(self, kind: Kind, value: str) -> None:
        if not value or value in self._by_value or is_placeholder(value):
            return
        template, _ = _form(kind)
        self._by_value[value] = template.format(n=self._next[kind])
        self._next[kind] += 1

    def substitute(self, text: str) -> str:
        if text in self._by_value:
            return self._by_value[text]
        for value in sorted(self._by_value, key=len, reverse=True):
            if len(value) >= _MIN_SUBSTRING_SECRET and value in text:
                text = text.replace(value, self._by_value[value])
        for _, pattern in PATTERN_KINDS:
            text = pattern.sub(lambda match: self._by_value.get(match.group(0), match.group(0)), text)
        return text


def _walk_strings(node: Any, field: str = "") -> Iterable[tuple[str, str]]:
    """Yield (field name, string) for every string in a JSON value, dict keys included."""
    if field in OPAQUE_FIELDS:
        return
    if isinstance(node, str):
        yield field, node
    elif isinstance(node, dict):
        for key, value in node.items():
            yield "", key
            yield from _walk_strings(value, key)
    elif isinstance(node, list):
        for item in node:
            yield from _walk_strings(item, field)


def _rewrite(node: Any, table: PlaceholderTable, field: str = "") -> Any:
    if field in OPAQUE_FIELDS:
        return node
    if isinstance(node, str):
        return table.substitute(node)
    if isinstance(node, dict):
        return {table.substitute(key): _rewrite(value, table, key) for key, value in node.items()}
    if isinstance(node, list):
        return [_rewrite(item, table, field) for item in node]
    return node


def anonymize(documents: list[Any], seeds: Iterable[tuple[Kind, str]] = ()) -> list[Any]:
    """Return the documents with every identifier replaced.

    Identifiers are the seeds (values the caller already knows are secret), strings under a
    field named in FIELD_KINDS, and anything shaped like an IPv4 or MAC address.
    """
    table = PlaceholderTable()
    strings = [(field, text) for document in documents for field, text in _walk_strings(document)]
    for _, text in strings:
        table.reserve(text)
    for kind, value in seeds:
        table.add(kind, value)
    for field, text in strings:
        kind = FIELD_KINDS.get(field.lower())
        if kind is not None:
            table.add(kind, text)
        for pattern_kind, pattern in PATTERN_KINDS:
            for match in pattern.findall(text):
                table.add(pattern_kind, match)
    return [_rewrite(document, table) for document in documents]


def dump_json(document: Any) -> str:
    return json.dumps(document, indent=2, ensure_ascii=True) + "\n"


def write_text_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.tmp")
    temp.write_text(text, encoding="utf-8", newline="\n")
    os.replace(temp, path)


def json_files(paths: Iterable[Path]) -> list[Path]:
    found: set[Path] = set()
    for path in paths:
        found.update(path.rglob("*.json") if path.is_dir() else [path])
    return sorted(found)


def anonymize_files(paths: Iterable[Path]) -> list[Path]:
    """Rewrite the JSON files in place and return the ones that changed."""
    files = json_files(paths)
    originals = [file.read_text(encoding="utf-8") for file in files]
    cleaned = anonymize([json.loads(text) for text in originals])
    changed = []
    for file, original, document in zip(files, originals, cleaned):
        text = dump_json(document)
        if text != original:
            write_text_atomic(file, text)
            changed.append(file)
    return changed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("paths", nargs="+", type=Path, help="JSON files or folders to rewrite in place")
    args = parser.parse_args(argv)
    changed = anonymize_files(args.paths)
    for file in changed:
        print(f"anonymized {file}")
    print(f"{len(changed)} file(s) changed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
