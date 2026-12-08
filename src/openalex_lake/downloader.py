"""Reproducible Bronze downloader for OpenAlex frozen manifests.

Reads `manifests/manifest_<tier>.json` and `manifests/manifest_dimensions.json`,
downloads files in parallel from public OpenAlex S3 (anonymous HTTPS/S3),
verifies `content_length`, and writes to either:
  - MinIO / S3 (`s3://bronze/openalex/2026-10-14` or `s3a://...`), or
  - a local directory (`/data/bronze/openalex/2026-10-14`).

For `authors` (Parquet, 74 GB full vs ~4.23 GB projected), `--project-authors`
reads only the 9 columns listed in `manifest_dimensions.json` using PyArrow
range-GETs directly from anonymous S3.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
import os
from pathlib import Path
import sys
import tempfile
import time
import urllib.error
import urllib.request

from .bronze import DIMENSION_ENTITIES, OPENALEX_DATA_PREFIX, SNAPSHOT_DATE, TIERS, load_manifest

OPENALEX_HTTPS_PREFIX = "https://openalex.s3.amazonaws.com/data/"


@dataclass(frozen=True)
class DownloadTask:
    entity: str
    url: str
    rel_path: str
    expected_bytes: int | None
    fmt: str
    columns: tuple[str, ...] | None = None


def s3_url_to_https(url: str) -> str:
    if not url.startswith(OPENALEX_DATA_PREFIX):
        raise ValueError(f"Expected {OPENALEX_DATA_PREFIX}..., got {url}")
    return OPENALEX_HTTPS_PREFIX + url[len(OPENALEX_DATA_PREFIX):]


def build_tasks(
    tier: str,
    entities: set[str] | None = None,
    authors_limit_files: int | None = None,
    works_limit_files: int | None = None,
) -> list[DownloadTask]:
    works_manifest = load_manifest(f"manifest_{tier}.json")
    dims_manifest = load_manifest("manifest_dimensions.json")

    tasks: list[DownloadTask] = []

    def _add(entity: str, section: dict, limit: int | None = None) -> None:
        if entities is not None and entity not in entities:
            return
        fmt = section.get("format", "jsonl.gz")
        cols = tuple(section["columns"]) if "columns" in section else None
        files = section["files"][:limit] if limit else section["files"]
        for entry in files:
            url = entry["url"]
            rel = url[len(OPENALEX_DATA_PREFIX):]
            tasks.append(
                DownloadTask(
                    entity=entity,
                    url=url,
                    rel_path=rel,
                    expected_bytes=entry.get("content_length"),
                    fmt=fmt,
                    columns=cols,
                )
            )

    _add("works", works_manifest["entities"]["works"], works_limit_files)
    for ent in DIMENSION_ENTITIES:
        limit = authors_limit_files if ent == "authors" else None
        _add(ent, dims_manifest["entities"][ent], limit)
    return tasks


def _parse_s3_dest(dest: str) -> tuple[str, str]:
    clean = dest.replace("s3a://", "s3://", 1)
    without_scheme = clean[len("s3://"):]
    bucket, _, prefix = without_scheme.partition("/")
    return bucket, prefix.strip("/")


def _make_s3_client(endpoint: str | None, access_key: str | None, secret_key: str | None):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
        config=Config(retries={"max_attempts": 5, "mode": "standard"}),
    )


def _s3_object_matches(client, bucket: str, key: str, expected_bytes: int | None) -> bool:
    try:
        head = client.head_object(Bucket=bucket, Key=key)
        if expected_bytes is None:
            return True
        return int(head["ContentLength"]) == int(expected_bytes)
    except Exception:
        return False


def _download_http_to_file(https_url: str, target: Path, expected_bytes: int | None, retries: int = 4) -> int:
    target.parent.mkdir(parents=True, exist_ok=True)
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(https_url, headers={"User-Agent": "openalex-lake-downloader/0.1"})
            with urllib.request.urlopen(req, timeout=120) as resp, open(target, "wb") as out:
                total = 0
                while True:
                    chunk = resp.read(1024 * 1024)
                    if not chunk:
                        break
                    out.write(chunk)
                    total += len(chunk)
            if expected_bytes is not None and total != expected_bytes:
                raise IOError(f"Size mismatch for {https_url}: got {total}, expected {expected_bytes}")
            return total
        except Exception as exc:
            if attempt == retries:
                raise RuntimeError(f"Failed {https_url} after {retries} attempts: {exc}") from exc
            time.sleep(min(2**attempt, 15))
    return 0


def _project_authors_parquet_to_file(s3_url: str, columns: tuple[str, ...], target: Path, retries: int = 4) -> int:
    import pyarrow.fs as pafs
    import pyarrow.parquet as pq

    target.parent.mkdir(parents=True, exist_ok=True)
    s3_key = s3_url[len("s3://"):]
    for attempt in range(1, retries + 1):
        try:
            fs = pafs.S3FileSystem(anonymous=True, region="us-east-1")
            table = pq.read_table(s3_key, filesystem=fs, columns=list(columns))
            pq.write_table(table, target, compression="zstd")
            return target.stat().st_size
        except Exception as exc:
            if attempt == retries:
                raise RuntimeError(f"Failed projecting {s3_url} after {retries} attempts: {exc}") from exc
            time.sleep(min(2**attempt, 15))
    return 0


def _run_one(
    task: DownloadTask,
    dest: str,
    project_authors: bool,
    s3_endpoint: str | None,
    access_key: str | None,
    secret_key: str | None,
) -> tuple[str, int, str]:
    is_s3 = dest.startswith("s3://") or dest.startswith("s3a://")
    use_projection = project_authors and task.entity == "authors" and task.fmt == "parquet" and task.columns

    if not is_s3:
        out_path = Path(dest) / task.rel_path
        if out_path.exists():
            if use_projection and out_path.stat().st_size > 0:
                return task.rel_path, out_path.stat().st_size, "skipped"
            if not use_projection and task.expected_bytes is not None and out_path.stat().st_size == task.expected_bytes:
                return task.rel_path, out_path.stat().st_size, "skipped"
        if use_projection:
            size = _project_authors_parquet_to_file(task.url, task.columns, out_path)
            return task.rel_path, size, "projected"
        size = _download_http_to_file(s3_url_to_https(task.url), out_path, task.expected_bytes)
        return task.rel_path, size, "downloaded"

    bucket, prefix = _parse_s3_dest(dest)
    key = f"{prefix}/{task.rel_path}" if prefix else task.rel_path
    client = _make_s3_client(s3_endpoint, access_key, secret_key)

    if use_projection:
        if _s3_object_matches(client, bucket, key, None):
            return task.rel_path, 0, "skipped"
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_file = Path(tmpdir) / Path(task.rel_path).name
            size = _project_authors_parquet_to_file(task.url, task.columns, tmp_file)
            client.upload_file(str(tmp_file), bucket, key)
        return task.rel_path, size, "projected"

    if _s3_object_matches(client, bucket, key, task.expected_bytes):
        return task.rel_path, task.expected_bytes or 0, "skipped"

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_file = Path(tmpdir) / Path(task.rel_path).name
        size = _download_http_to_file(s3_url_to_https(task.url), tmp_file, task.expected_bytes)
        client.upload_file(str(tmp_file), bucket, key)
    return task.rel_path, size, "uploaded"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Download OpenAlex Bronze subset to MinIO/S3 or local disk.")
    parser.add_argument("--tier", choices=TIERS, default="micro", help="Frozen manifest tier (default: micro)")
    parser.add_argument(
        "--dest",
        default=os.environ.get("LAKE_BRONZE_ROOT", f"s3://bronze/openalex/{SNAPSHOT_DATE}"),
        help="Destination root (s3://bucket/prefix or local directory path)",
    )
    parser.add_argument("--workers", type=int, default=8, help="Parallel download threads (default: 8)")
    parser.add_argument(
        "--entities",
        default=None,
        help="Comma-separated subset of entities (e.g. works,institutions,sources,topics,authors)",
    )
    parser.add_argument("--authors-limit-files", type=int, default=None, help="Limit number of authors files (dev)")
    parser.add_argument("--works-limit-files", type=int, default=None, help="Limit number of works files (dev)")
    parser.add_argument(
        "--project-authors",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Project authors Parquet to 9 manifest columns via PyArrow (~4.2 GB vs 74 GB). Default: true",
    )
    parser.add_argument("--s3-endpoint", default=os.environ.get("LAKE_S3_ENDPOINT"), help="MinIO endpoint URL")
    parser.add_argument("--dry-run", action="store_true", help="Print plan and totals without downloading")
    args = parser.parse_args(argv)

    entities = {e.strip() for e in args.entities.split(",") if e.strip()} if args.entities else None
    tasks = build_tasks(
        tier=args.tier,
        entities=entities,
        authors_limit_files=args.authors_limit_files,
        works_limit_files=args.works_limit_files,
    )

    total_declared_gb = sum(t.expected_bytes or 0 for t in tasks) / (1024**3)
    print(f"[openalex-download] tier={args.tier} files={len(tasks)} raw_manifest_gb={total_declared_gb:.2f} dest={args.dest}")
    if args.dry_run:
        by_ent: dict[str, int] = {}
        for t in tasks:
            by_ent[t.entity] = by_ent.get(t.entity, 0) + 1
        for ent, cnt in sorted(by_ent.items()):
            print(f"  - {ent}: {cnt} files")
        return 0

    access_key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")
    if (args.dest.startswith("s3://") or args.dest.startswith("s3a://")) and not access_key:
        print("[ERROR] AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY required for MinIO/S3 destination.", file=sys.stderr)
        return 2

    t0 = time.monotonic()
    done = 0
    total_bytes = 0
    errors = 0

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {
            pool.submit(
                _run_one,
                t,
                args.dest,
                args.project_authors,
                args.s3_endpoint,
                access_key,
                secret_key,
            ): t
            for t in tasks
        }
        for fut in as_completed(futures):
            task = futures[fut]
            done += 1
            try:
                rel, nbytes, status = fut.result()
                total_bytes += nbytes
                if done % 25 == 0 or done == len(tasks) or status != "skipped":
                    print(f"[{done}/{len(tasks)}] {status:10s} {rel} ({nbytes / (1024**2):.2f} MB)")
            except Exception as exc:
                errors += 1
                print(f"[{done}/{len(tasks)}] ERROR {task.rel_path}: {exc}", file=sys.stderr)

    elapsed = time.monotonic() - t0
    print(
        f"[openalex-download] finished in {elapsed:.1f}s | transferred={total_bytes / (1024**3):.2f} GB | errors={errors}"
    )
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
