"""Explicit read schemas for Bronze JSONL (projection pushdown, no schema inference).

Only the fields used by the Silver mapping (docs/DATA_MODEL.md section 4.3) are declared, so the
JSON parser skips everything else (abstract_inverted_index, locations, counts_by_year, ...).
Field names were checked against snapshot 2026-10-14 samples.
"""

from __future__ import annotations

from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)


def _s(name, dtype=StringType()):
    return StructField(name, dtype)


_ID_NAME = StructType([_s("id"), _s("display_name")])

WORKS = StructType([
    _s("id"),
    _s("doi"),
    _s("title"),
    _s("publication_year", IntegerType()),
    _s("publication_date"),
    _s("type"),
    _s("language"),
    _s("is_xpac", BooleanType()),
    _s("is_retracted", BooleanType()),
    _s("is_paratext", BooleanType()),
    _s("cited_by_count", IntegerType()),
    _s("fwci", DoubleType()),
    _s("open_access", StructType([_s("is_oa", BooleanType()), _s("oa_status")])),
    _s("primary_location", StructType([_s("source", StructType([_s("id")]))])),
    _s("primary_topic", StructType([
        _s("id"), _s("subfield", _ID_NAME), _s("field", _ID_NAME), _s("domain", _ID_NAME)])),
    _s("topics", ArrayType(StructType([_s("id"), _s("score", DoubleType())]))),
    _s("authorships", ArrayType(StructType([
        _s("author", StructType([_s("id"), _s("display_name")])),
        _s("author_position"),
        _s("is_corresponding", BooleanType()),
        _s("countries", ArrayType(StringType())),
        _s("institutions", ArrayType(StructType([_s("id"), _s("country_code")]))),
    ]))),
    _s("referenced_works", ArrayType(StringType())),
    _s("updated_date"),
])

INSTITUTIONS = StructType([
    _s("id"), _s("ror"), _s("display_name"), _s("country_code"), _s("type"),
    _s("is_super_system", BooleanType()),
    _s("geo", StructType([_s("city"), _s("latitude", DoubleType()), _s("longitude", DoubleType())])),
    _s("works_count", LongType()), _s("cited_by_count", LongType()),
    _s("updated_date"),
])

SOURCES = StructType([
    _s("id"), _s("display_name"), _s("type"), _s("issn_l"),
    _s("is_oa", BooleanType()), _s("is_in_doaj", BooleanType()), _s("is_core", BooleanType()),
    _s("host_organization"), _s("host_organization_name"), _s("country_code"),
    _s("works_count", LongType()), _s("cited_by_count", LongType()),
    _s("updated_date"),
])

TOPICS = StructType([
    _s("id"), _s("display_name"),
    _s("subfield", _ID_NAME), _s("field", _ID_NAME), _s("domain", _ID_NAME),
    _s("works_count", LongType()), _s("cited_by_count", LongType()),
    _s("updated_date"),
])
