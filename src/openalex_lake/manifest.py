"""Deterministic, reproducible subset manifests for the OpenAlex snapshot.

Pipeline (see docs/DATA_MODEL.md, section "Subset-selection strategy"):

1. ``profile``: for every ``works`` partition (``updated_date=...``) of at least ``--min-partition-gb``,
   range-GET the first ``--probe-mb`` MB of up to 3 files (first / middle / last part), decode the gzip
   prefix and measure the share of *eligible* works (publication_year in range, core research type,
   not xpac, not paratext). Result is cached in ``works_partition_profile.json`` (committed to Git).
2. ``build``: rank partitions by eligible share (ties: newest updated_date first), keep those above
   ``--min-eligible-share``, order files round-robin across those partitions (k-th file of every
   partition in rank order) and fill the tiers greedily and *nested* (micro ⊆ small ⊆ medium ⊆ large)
   up to each tier's compressed-size cap.
3. Dimensions (institutions, sources, topics, subfields, fields, domains) are taken 100%; authors are
   taken 100% from the Parquet copy with column projection, then semi-joined to the selected works in
   Spark (see docs/DATA_MODEL.md).

Only the standard library is needed; ``pyarrow`` (extra ``parquet``) is used solely to measure the
projected size of the authors Parquet files (``--measure-authors``).
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.request
import zlib
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

S3_HTTP = "https://openalex.s3.amazonaws.com/"
DEFAULT_SOURCE = S3_HTTP + "data/jsonl/manifest.json"
PARQUET_SOURCE = S3_HTTP + "data/parquet/manifest.json"

# Compressed (.gz) size caps per tier, upper bounds of docs/PROJECT_PLAN_7_DAYS.md section 4.
TIER_CAPS = {
    "micro": 250_000_000,
    "small": 2_000_000_000,
    "medium": 8_000_000_000,
    "large": 20_000_000_000,
}
CORE_TYPES = frozenset({"article", "review", "conference-paper", "preprint", "book-chapter", "letter"})
DIMENSION_ENTITIES = ("institutions", "sources", "topics", "subfields", "fields", "domains")
AUTHOR_COLUMNS = (
    "id", "orcid", "display_name", "works_count", "cited_by_count",
    "summary_stats", "last_known_institutions", "created_date", "updated_date",
)


# --------------------------------------------------------------------------- helpers
def to_http(url: str) -> str:
    return url.replace("s3://openalex/", S3_HTTP)


def partition_of(url: str) -> str:
    return url.split("updated_date=")[1].split("/")[0]


def load_json(src: str) -> dict:
    if src.startswith(("http://", "https://")):
        with urllib.request.urlopen(src, timeout=300) as r:
            return json.loads(r.read())
    return json.loads(Path(src).read_text(encoding="utf-8"))


def entity(manifest: dict, name: str) -> dict:
    return next(e for e in manifest["entities"] if e["entity"] == name)


def file_entry(f: dict) -> dict:
    return {"url": f["url"], "content_length": f["meta"]["content_length"],
            "record_count": f["meta"]["record_count"]}


def is_eligible(work: dict, year_min: int, year_max: int) -> bool:
    year = work.get("publication_year") or 0
    return (year_min <= year <= year_max and work.get("type") in CORE_TYPES
            and not work.get("is_xpac") and not work.get("is_paratext"))


# --------------------------------------------------------------------------- profile
def probe_file(url: str, probe_bytes: int, year_min: int, year_max: int) -> dict:
    req = urllib.request.Request(to_http(url), headers={"Range": f"bytes=0-{probe_bytes - 1}"})
    with urllib.request.urlopen(req, timeout=180) as r:
        raw = r.read()
    text = zlib.decompressobj(wbits=47).decompress(raw).decode("utf-8", "ignore")
    lines = text.split("\n")[:-1]  # last line is truncated by the byte range
    n = eligible = in_years = core = xpac = authors = 0
    for line in lines:
        w = json.loads(line)
        n += 1
        y = w.get("publication_year") or 0
        in_years += year_min <= y <= year_max
        core += w.get("type") in CORE_TYPES
        xpac += bool(w.get("is_xpac"))
        authors += len(w.get("authorships") or [])
        eligible += is_eligible(w, year_min, year_max)
    return {"n": n, "eligible": eligible, "in_years": in_years, "core": core, "xpac": xpac, "authors": authors}


def profile_partitions(manifest: dict, min_gb: float, probe_mb: float, year_min: int, year_max: int,
                       threads: int = 8) -> dict:
    parts: dict[str, list] = defaultdict(list)
    for f in entity(manifest, "works")["files"]:
        parts[partition_of(f["url"])].append(f)

    jobs = []  # (partition, url)
    for d, files in parts.items():
        if sum(f["meta"]["content_length"] for f in files) / 1e9 < min_gb:
            continue
        files = sorted(files, key=lambda f: f["url"])
        picks = {files[0]["url"], files[len(files) // 2]["url"], files[-1]["url"]}
        jobs += [(d, u) for u in sorted(picks)]

    probe_bytes = int(probe_mb * 1024 * 1024)
    with ThreadPoolExecutor(threads) as ex:
        results = list(ex.map(lambda j: (j[0], probe_file(j[1], probe_bytes, year_min, year_max)), jobs))

    agg: dict[str, dict] = defaultdict(lambda: defaultdict(int))
    for d, r in results:
        for k, v in r.items():
            agg[d][k] += v
        agg[d]["probed_files"] += 1

    rows = []
    for d in sorted(agg):
        a, files = agg[d], parts[d]
        n = a["n"] or 1
        rows.append({
            "updated_date": d,
            "files": len(files),
            "content_length": sum(f["meta"]["content_length"] for f in files),
            "record_count": sum(f["meta"]["record_count"] for f in files),
            "probed_files": a["probed_files"],
            "probed_records": a["n"],
            "share_eligible": round(a["eligible"] / n, 4),
            "share_year_in_range": round(a["in_years"] / n, 4),
            "share_core_type": round(a["core"] / n, 4),
            "share_xpac": round(a["xpac"] / n, 4),
            "avg_authors_per_work": round(a["authors"] / n, 2),
        })
    return {
        "snapshot_date": manifest["date"],
        "probe": {"min_partition_gb": min_gb, "probe_mb_per_file": probe_mb, "files_per_partition": 3,
                  "year_range": [year_min, year_max], "core_types": sorted(CORE_TYPES),
                  "eligible_rule": "year in range AND type in core_types AND NOT is_xpac AND NOT is_paratext"},
        "partitions": rows,
    }


# --------------------------------------------------------------------------- tiers
def select_tiers(manifest: dict, profile: dict, min_share: float, caps: dict[str, int] = TIER_CAPS) -> dict:
    share = {p["updated_date"]: p["share_eligible"] for p in profile["partitions"]}
    pool_parts = [d for d, s in share.items() if s >= min_share]
    # Rank: highest eligible share first, then newest partition first (deterministic tie-break).
    ranked = sorted(sorted(pool_parts, reverse=True), key=lambda d: -share[d])
    rank = {d: i for i, d in enumerate(ranked)}
    # Round-robin across partitions (k-th file of every partition in rank order, then k+1-th, ...)
    # so every tier mixes several update batches instead of exhausting the top partition first.
    by_part: dict[str, list] = defaultdict(list)
    for f in entity(manifest, "works")["files"]:
        if partition_of(f["url"]) in rank:
            by_part[partition_of(f["url"])].append(f)
    pos = {f["url"]: i for files in by_part.values() for i, f in enumerate(sorted(files, key=lambda f: f["url"]))}
    pool = sorted((f for files in by_part.values() for f in files),
                  key=lambda f: (pos[f["url"]], rank[partition_of(f["url"])]))

    chosen: list[dict] = []
    chosen_urls: set[str] = set()
    tiers = {}
    for tier, cap in sorted(caps.items(), key=lambda kv: kv[1]):
        size = sum(f["meta"]["content_length"] for f in chosen)
        for f in pool:  # nested greedy fill: keep everything chosen so far, add what still fits
            if f["url"] in chosen_urls:
                continue
            if size + f["meta"]["content_length"] <= cap:
                chosen.append(f)
                chosen_urls.add(f["url"])
                size += f["meta"]["content_length"]
        files = sorted(chosen, key=lambda f: f["url"])
        est_eligible = sum(f["meta"]["record_count"] * share[partition_of(f["url"])] for f in files)
        tiers[tier] = {
            "cap_bytes": cap,
            "files": [file_entry(f) for f in files],
            "totals": {
                "files": len(files),
                "content_length": sum(f["meta"]["content_length"] for f in files),
                "record_count": sum(f["meta"]["record_count"] for f in files),
                "estimated_eligible_works": int(est_eligible),
                "partitions": sorted({partition_of(f["url"]) for f in files}),
            },
        }
    return {"pool_partitions": sorted(rank, key=rank.get), "tiers": tiers}


# --------------------------------------------------------------------------- dimensions
def measure_projection(parquet_files: list[dict], columns: tuple[str, ...], threads: int = 16) -> dict:
    import pyarrow.fs as pafs  # optional dependency (extra "parquet")
    import pyarrow.parquet as pq

    s3 = pafs.S3FileSystem(anonymous=True, region="us-east-1")

    def one(f: dict) -> tuple[int, int]:
        md = pq.ParquetFile(f["url"].replace("s3://", ""), filesystem=s3).metadata
        total = proj = 0
        for g in range(md.num_row_groups):
            rg = md.row_group(g)
            for c in range(rg.num_columns):
                col = rg.column(c)
                total += col.total_compressed_size
                if col.path_in_schema.split(".")[0] in columns:
                    proj += col.total_compressed_size
        return total, proj

    with ThreadPoolExecutor(threads) as ex:
        sizes = list(ex.map(one, parquet_files))
    total = sum(t for t, _ in sizes)
    proj = sum(p for _, p in sizes)
    return {"column_chunks_bytes_total": total, "column_chunks_bytes_projected": proj,
            "projected_share": round(proj / total, 4) if total else None}


def build_dimensions(manifest: dict, parquet_manifest: dict, measure_authors: bool) -> dict:
    dims = {}
    for name in DIMENSION_ENTITIES:
        e = entity(manifest, name)
        dims[name] = {"format": "jsonl.gz", "selection": "full",
                      "files": [file_entry(f) for f in sorted(e["files"], key=lambda f: f["url"])],
                      "totals": {"files": len(e["files"]), "content_length": e["content_length"],
                                 "record_count": e["record_count"]}}
    a = entity(parquet_manifest, "authors")
    files = sorted(a["files"], key=lambda f: f["url"])
    authors = {
        "format": "parquet",
        "selection": "full rows, projected columns; semi-joined to selected works in Spark ETL",
        "columns": list(AUTHOR_COLUMNS),
        "files": [file_entry(f) for f in files],
        "totals": {"files": len(files), "content_length": a["content_length"], "record_count": a["record_count"]},
    }
    if measure_authors:
        authors["projection"] = measure_projection(files, AUTHOR_COLUMNS)
    dims["authors"] = authors
    return dims


# --------------------------------------------------------------------------- CLI
def write_json(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="openalex-manifest", description=__doc__.split("\n\n")[0])
    p.add_argument("--source", default=DEFAULT_SOURCE, help="OpenAlex JSONL snapshot manifest (URL or path)")
    p.add_argument("--parquet-source", default=PARQUET_SOURCE, help="OpenAlex Parquet snapshot manifest")
    p.add_argument("--out", default="manifests", help="output directory")
    p.add_argument("--profile", default=None,
                   help="reuse an existing works_partition_profile.json instead of probing S3")
    p.add_argument("--min-partition-gb", type=float, default=1.0)
    p.add_argument("--probe-mb", type=float, default=2.0)
    p.add_argument("--year-min", type=int, default=2015)
    p.add_argument("--year-max", type=int, default=2025)
    p.add_argument("--min-eligible-share", type=float, default=0.3)
    p.add_argument("--measure-authors", action="store_true",
                   help="read authors Parquet footers to measure projected size (needs extra 'parquet')")
    args = p.parse_args(argv)

    out = Path(args.out)
    manifest = load_json(args.source)
    snapshot = {"date": manifest["date"], "jsonl_manifest": args.source, "parquet_manifest": args.parquet_source}

    if args.profile:
        profile = load_json(args.profile)
        if profile["snapshot_date"] != manifest["date"]:
            print(f"profile is for snapshot {profile['snapshot_date']}, manifest is {manifest['date']}", file=sys.stderr)
            return 2
    else:
        print("profiling works partitions (range GETs) ...", file=sys.stderr)
        profile = profile_partitions(manifest, args.min_partition_gb, args.probe_mb, args.year_min, args.year_max)
    write_json(out / "works_partition_profile.json", profile)

    sel = select_tiers(manifest, profile, args.min_eligible_share)
    rule = {
        "description": "Rank works partitions by eligible share (desc, ties newest first), keep share >= "
                       "min_eligible_share, order files round-robin across partitions (k-th file of each "
                       "partition in rank order), fill tiers greedily and nested "
                       "(micro ⊆ small ⊆ medium ⊆ large) up to each compressed-size cap.",
        "min_eligible_share": args.min_eligible_share,
        "year_range_for_etl_filter": [args.year_min, args.year_max],
        "pool_partitions_ranked": sel["pool_partitions"],
    }
    for tier, t in sel["tiers"].items():
        write_json(out / f"manifest_{tier}.json", {
            "manifest_version": 1,
            "tier": tier,
            "snapshot": snapshot,
            "selection_rule": rule,
            "requires": ["manifest_dimensions.json"],
            "entities": {"works": {"format": "jsonl.gz", "files": t["files"]}},
            "totals": t["totals"] | {"cap_bytes": t["cap_bytes"]},
        })
        tt = t["totals"]
        print(f"{tier:7} files={tt['files']:4} GB={tt['content_length'] / 1e9:7.2f} "
              f"works={tt['record_count']:>11,} est_eligible={tt['estimated_eligible_works']:>11,} "
              f"partitions={len(tt['partitions'])}", file=sys.stderr)

    parquet_manifest = load_json(args.parquet_source)
    if parquet_manifest["date"] != manifest["date"]:
        print("JSONL and Parquet manifests are from different snapshots", file=sys.stderr)
        return 2
    write_json(out / "manifest_dimensions.json", {
        "manifest_version": 1,
        "snapshot": snapshot,
        "entities": build_dimensions(manifest, parquet_manifest, args.measure_authors),
    })
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
