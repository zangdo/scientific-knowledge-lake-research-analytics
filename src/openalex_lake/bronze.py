"""Map frozen manifest URLs (s3://openalex/data/...) to Bronze paths on MinIO.

Bronze keeps the OpenAlex relative layout under a snapshot root (docs/DATA_MODEL.md section 3):

    s3://openalex/data/jsonl/works/updated_date=2026-05-21/part_0001.gz
 -> <bronze_root>/jsonl/works/updated_date=2026-05-21/part_0001.gz

`bronze_root` examples:
    s3a://bronze/openalex/2026-10-14           MinIO (default, LAKE_BRONZE_ROOT overrides)
    file:///data/bronze/openalex/2026-10-14    local mirror for dev
    s3a://openalex/data                        read OpenAlex S3 directly (anonymous, slow)
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from .resources import manifests_dir

OPENALEX_DATA_PREFIX = "s3://openalex/data/"
SNAPSHOT_DATE = "2026-10-14"
DEFAULT_BRONZE_ROOT = f"s3a://bronze/openalex/{SNAPSHOT_DATE}"
TIERS = ("micro", "small", "medium", "large")
DIMENSION_ENTITIES = ("institutions", "sources", "topics", "authors")


def default_bronze_root() -> str:
    return os.environ.get("LAKE_BRONZE_ROOT", DEFAULT_BRONZE_ROOT)


def bronze_path(url: str, bronze_root: str) -> str:
    if not url.startswith(OPENALEX_DATA_PREFIX):
        raise ValueError(f"not an OpenAlex snapshot URL: {url}")
    return bronze_root.rstrip("/") + "/" + url[len(OPENALEX_DATA_PREFIX):]


def load_manifest(name: str, directory: Path | None = None) -> dict:
    path = (directory or manifests_dir()) / name
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def tier_inputs(tier: str, bronze_root: str, directory: Path | None = None) -> dict[str, list[str]]:
    """Bronze paths per entity for one tier: works from manifest_<tier>.json, dims shared."""
    if tier not in TIERS:
        raise ValueError(f"tier must be one of {TIERS}, got {tier!r}")
    works = load_manifest(f"manifest_{tier}.json", directory)
    dims = load_manifest("manifest_dimensions.json", directory)
    for m in (works, dims):
        if m["snapshot"]["date"] != SNAPSHOT_DATE:
            raise ValueError(f"manifest snapshot {m['snapshot']['date']} != {SNAPSHOT_DATE}")
    out = {"works": [bronze_path(f["url"], bronze_root) for f in works["entities"]["works"]["files"]]}
    for ent in DIMENSION_ENTITIES:
        out[ent] = [bronze_path(f["url"], bronze_root) for f in dims["entities"][ent]["files"]]
    return out


def tier_totals(tier: str, directory: Path | None = None) -> dict:
    return load_manifest(f"manifest_{tier}.json", directory)["totals"]
