"""Locate repo resources (sql/, manifests/) from a source checkout or an installed wheel.

The wheel force-includes `sql/` and `manifests/` under `openalex_lake/` (see pyproject.toml), so the
same code works when the package is copied into the Spark image. `LAKE_SQL_DIR` /
`LAKE_MANIFESTS_DIR` override both locations.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from string import Template

_PKG_DIR = Path(__file__).resolve().parent
_REPO_DIR = _PKG_DIR.parents[1]  # src/openalex_lake -> repo root


def resource_dir(name: str) -> Path:
    env = os.environ.get(f"LAKE_{name.upper()}_DIR")
    candidates = [Path(env)] if env else []
    candidates += [_PKG_DIR / name, _REPO_DIR / name]
    for c in candidates:
        if c.is_dir():
            return c
    raise FileNotFoundError(f"resource directory '{name}' not found in {[str(c) for c in candidates]}")


def sql_path(*parts: str) -> Path:
    return resource_dir("sql").joinpath(*parts)


def manifests_dir() -> Path:
    return resource_dir("manifests")


# --------------------------------------------------------------------------------------- SQL files
_LINE_COMMENT = re.compile(r"--[^\n]*")


def split_sql(text: str) -> list[str]:
    """Split a SQL script into statements on ';' outside quotes; drops `--` comments."""
    statements, buf, quote = [], [], None
    i = 0
    while i < len(text):
        ch = text[i]
        if quote:
            buf.append(ch)
            if ch == quote:
                quote = None
        elif ch in ("'", '"', "`"):
            quote = ch
            buf.append(ch)
        elif ch == "-" and text.startswith("--", i):
            m = _LINE_COMMENT.match(text, i)
            i = m.end()
            continue
        elif ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf = []
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def render_sql(text: str, params: dict[str, object]) -> str:
    """Substitute ${name} placeholders; unknown placeholders raise KeyError."""
    return Template(text).substitute({k: str(v) for k, v in params.items()})


def retarget(sql: str, mapping: dict[str, str]) -> str:
    """Rename fully-qualified namespaces, e.g. {'lake.silver': 'lake.silver_small'}."""
    for src, dst in mapping.items():
        if src != dst:
            sql = re.sub(rf"\b{re.escape(src)}\.", f"{dst}.", sql)
            sql = re.sub(rf"\b{re.escape(src)}\b(?=\s*;|\s*$)", dst, sql)
    return sql
