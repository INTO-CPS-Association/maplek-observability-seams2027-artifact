"""Shared checker flags and parsing of complete, retained stdout rows."""
from __future__ import annotations

from typing import Dict

FLAGS = ["--runtime", "dataflow", "--semantics", "gradual-typed-untimed",
         "--execution-policy", "synchronous", "--output-stdout"]


def parse(stdout: str) -> Dict[str, Dict[int, str]]:
    """``name[row] = value`` lines as ``{name: {row: value}}``."""
    rows: Dict[str, Dict[int, str]] = {}
    for line in stdout.splitlines():
        key, sep, value = line.partition(" = ")
        name, bracket, row = key.partition("[")
        if sep and bracket and row.endswith("]") and row[:-1].isdigit():
            rows.setdefault(name, {})[int(row[:-1])] = value
    return rows
