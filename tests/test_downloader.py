"""Unit tests for the OpenAlex Bronze downloader (no network/MinIO required)."""

from openalex_lake.downloader import (
    OPENALEX_HTTPS_PREFIX,
    _parse_s3_dest,
    build_tasks,
    s3_url_to_https,
)


def test_s3_url_to_https():
    url = "s3://openalex/data/jsonl/works/updated_date=2026-05-21/part_0001.gz"
    assert s3_url_to_https(url) == OPENALEX_HTTPS_PREFIX + "jsonl/works/updated_date=2026-05-21/part_0001.gz"


def test_parse_s3_dest():
    assert _parse_s3_dest("s3://bronze/openalex/2026-10-14") == ("bronze", "openalex/2026-10-14")
    assert _parse_s3_dest("s3a://bronze/openalex/2026-10-14/") == ("bronze", "openalex/2026-10-14")


def test_build_tasks_micro_and_limits():
    tasks = build_tasks("micro", entities={"works", "authors"}, authors_limit_files=2)
    works_tasks = [t for t in tasks if t.entity == "works"]
    author_tasks = [t for t in tasks if t.entity == "authors"]
    assert len(works_tasks) > 0
    assert len(author_tasks) == 2
    assert author_tasks[0].fmt == "parquet"
    assert author_tasks[0].columns is not None
    assert "id" in author_tasks[0].columns
