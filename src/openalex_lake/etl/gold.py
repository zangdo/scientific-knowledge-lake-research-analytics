"""Silver -> Gold: run the Spark SQL scripts in sql/gold/ (5 analytics groups).

    uv run --extra spark openalex-gold                         # all groups, lake.silver -> lake.gold
    openalex-gold --only 02,05 --param min_works=10            # subset + parameter override
    openalex-gold --silver silver_small --gold gold_small      # per-tier namespaces

Each statement is timed; the summary (table -> rows, seconds) is printed as JSON.
"""

from __future__ import annotations

import argparse
import json
import time

from ..resources import render_sql, sql_path, split_sql
from ..spark import catalog_name, get_spark

DEFAULT_PARAMS = {
    "end_year": 2025,          # emerging topics: last year of the growth window
    "window_years": 3,         # CAGR window
    "min_works": 30,           # noise filter: works in base year
    "min_author_works": 2,     # author_impact keeps authors with >= N works in the lake
}
TBLPROPS = "TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')"


def gold_scripts(only: list[str] | None = None) -> list:
    files = sorted(sql_path("gold").glob("*.sql"))
    if only:
        files = [f for f in files if any(f.name.startswith(o) for o in only)]
    return files


def parse_params(pairs: list[str]) -> dict:
    out = dict(DEFAULT_PARAMS)
    for p in pairs or []:
        k, _, v = p.partition("=")
        if not _ or k not in DEFAULT_PARAMS:
            raise SystemExit(f"bad --param {p!r}; known: {sorted(DEFAULT_PARAMS)}")
        out[k] = int(v)
    return out


def render_script(path, silver_ns: str, gold_ns: str, params: dict) -> list[str]:
    text = path.read_text(encoding="utf-8")
    return split_sql(render_sql(text, {"silver": silver_ns, "gold": gold_ns, "tblprops": TBLPROPS, **params}))


def run(argv=None) -> dict:
    p = argparse.ArgumentParser(prog="openalex-gold", description=__doc__.split("\n\n")[0])
    p.add_argument("--silver", default="silver", help="Silver namespace (default: silver)")
    p.add_argument("--gold", default="gold", help="Gold namespace (default: gold)")
    p.add_argument("--only", default="", help="comma list of script prefixes, e.g. 01,05")
    p.add_argument("--param", action="append", default=[], help="key=value, e.g. min_works=10")
    args = p.parse_args(argv)

    params = parse_params(args.param)
    cat = catalog_name()
    silver_ns, gold_ns = f"{cat}.{args.silver}", f"{cat}.{args.gold}"
    spark = get_spark("openalex-gold")
    summary = {"silver": silver_ns, "gold": gold_ns, "params": params, "statements": []}
    t_all = time.time()
    for path in gold_scripts([o for o in args.only.split(",") if o]):
        for stmt in render_script(path, silver_ns, gold_ns, params):
            head = " ".join(stmt.split())[:90]
            spark.sparkContext.setJobGroup(f"gold:{path.stem}", head)
            t0 = time.time()
            spark.sql(stmt)
            secs = round(time.time() - t0, 2)
            entry = {"script": path.name, "sql": head, "seconds": secs}
            if stmt.upper().startswith("CREATE OR REPLACE TABLE"):
                table = stmt.split()[4]
                entry["table"] = table
                entry["rows"] = spark.table(table).count()
            summary["statements"].append(entry)
            print(f"  {secs:8.2f}s  {entry.get('rows', ''):>12}  {head}", flush=True)
    summary["elapsed_seconds"] = round(time.time() - t_all, 2)
    print(json.dumps(summary, indent=2, default=str))
    return summary


def main(argv=None) -> None:
    """Console-script entry point (returns None so the exit code is 0)."""
    run(argv)


if __name__ == "__main__":
    main()
