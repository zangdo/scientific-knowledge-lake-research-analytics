from openalex_lake.manifest import is_eligible, select_tiers


def _manifest():
    files = []
    sizes = {"2026-10-01": [60, 40, 30], "2026-10-02": [120, 10, 90], "2026-10-03": [500, 5]}
    for d, ss in sizes.items():
        for i, s in enumerate(ss):
            files.append({"url": f"s3://openalex/data/jsonl/works/updated_date={d}/part_{i:04d}.gz",
                          "meta": {"content_length": s, "record_count": s * 10}})
    return {"date": "2026-10-14", "entities": [{"entity": "works", "files": files}]}


PROFILE = {"partitions": [
    {"updated_date": "2026-10-01", "share_eligible": 0.8},
    {"updated_date": "2026-10-02", "share_eligible": 0.8},  # tie with 10-01 -> newer first
    {"updated_date": "2026-10-03", "share_eligible": 0.2},  # below threshold -> excluded
]}
CAPS = {"micro": 50, "small": 150, "large": 1000}


def test_tiers_are_nested_capped_and_deterministic():
    a = select_tiers(_manifest(), PROFILE, 0.5, CAPS)
    b = select_tiers(_manifest(), PROFILE, 0.5, CAPS)
    assert a == b
    urls = {t: {f["url"] for f in v["files"]} for t, v in a["tiers"].items()}
    assert urls["micro"] <= urls["small"] <= urls["large"]
    for tier, cap in CAPS.items():
        assert a["tiers"][tier]["totals"]["content_length"] <= cap


def test_ranking_and_threshold():
    sel = select_tiers(_manifest(), PROFILE, 0.5, CAPS)
    assert sel["pool_partitions"] == ["2026-10-02", "2026-10-01"]
    all_urls = {f["url"] for f in sel["tiers"]["large"]["files"]}
    assert not any("2026-10-03" in u for u in all_urls)
    # micro (cap 50), round-robin order: 10-02/p0=120 skip, 10-01/p0=60 skip, 10-02/p1=10 ok, 10-01/p1=40 ok
    micro = sel["tiers"]["micro"]
    assert micro["totals"]["content_length"] == 50
    assert micro["totals"]["partitions"] == ["2026-10-01", "2026-10-02"]  # mixes both partitions


def test_is_eligible():
    ok = {"publication_year": 2020, "type": "article", "is_xpac": False, "is_paratext": False}
    assert is_eligible(ok, 2015, 2025)
    assert not is_eligible(ok | {"publication_year": 2026}, 2015, 2025)
    assert not is_eligible(ok | {"type": "dataset"}, 2015, 2025)
    assert not is_eligible(ok | {"is_xpac": True}, 2015, 2025)
