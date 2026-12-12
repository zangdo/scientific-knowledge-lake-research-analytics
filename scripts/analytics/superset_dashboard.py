#!/usr/bin/env python3
"""superset_dashboard.py — dựng 8 biểu đồ + 2 KPI + 1 dashboard Superset từ
sql/analytics/trino/*.sql (dataset ảo, chạy trên Trino `lake`).

    python3 scripts/analytics/superset_dashboard.py                 # http://localhost:30888
    python3 scripts/analytics/superset_dashboard.py --base-url http://192.168.1.242:30888

Mỗi `-- name:` block trong sql/analytics/trino/*.sql trở thành 1 virtual dataset
(database `Trino Lake`). Script idempotent: dataset/chart/dashboard trùng tên sẽ
được cập nhật, không tạo bản sao.

Chỉ dùng thư viện chuẩn (urllib) để chạy được trên VM master, không cần pip.
"""
from __future__ import annotations

import argparse
import http.cookiejar
import json
import pathlib
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

DASH_SLUG = "openalex-analytics-large"
DASH_TITLE = "OpenAlex Knowledge Lake — Phân tích (Gold, tier large)"
DB_NAME = "Trino Lake"


# ----------------------------------------------------------------------------- HTTP
class Api:
    def __init__(self, base: str, user: str, password: str):
        self.base = base.rstrip("/")
        self.token = ""
        self.csrf = ""
        self.user = user
        self.password = password
        self.jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar))

    def raw(self, method: str, path: str, body=None) -> tuple[int, dict]:
        url = f"{self.base}{path}"
        data = None
        headers = {"Accept": "application/json", "Referer": self.base + "/"}
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if self.csrf and method in ("POST", "PUT", "DELETE"):
            headers["X-CSRFToken"] = self.csrf
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self.opener.open(req, timeout=180) as r:
                txt = r.read().decode() or "{}"
                return r.status, json.loads(txt)
        except urllib.error.HTTPError as e:
            txt = e.read().decode()
            try:
                payload = json.loads(txt)
            except Exception:
                payload = {"_raw": txt[:2000]}
            return e.code, payload

    def call(self, method: str, path: str, body=None):
        code, payload = self.raw(method, path, body)
        if code >= 400:
            raise RuntimeError(f"{method} {path} -> {code}: {json.dumps(payload, ensure_ascii=False)[:1500]}")
        return payload

    def login(self):
        payload = self.call(
            "POST",
            "/api/v1/security/login",
            {"username": self.user, "password": self.password, "provider": "db", "refresh": True},
        )
        self.token = payload["access_token"]
        # Flask-WTF bắt buộc X-CSRFToken cho POST/PUT kể cả khi dùng JWT
        self.csrf = self.call("GET", "/api/v1/security/csrf_token/").get("result", "")
        return self


# ----------------------------------------------------------------------------- SQL files
def parse_queries(sql_dir: pathlib.Path) -> dict[str, str]:
    """{name: sql} từ các file sql/analytics/trino/NN_*.sql (block `-- name: x`)."""
    queries: dict[str, str] = {}
    for f in sorted(sql_dir.glob("*.sql")):
        text = f.read_text(encoding="utf-8")
        parts = re.split(r"^-- name:\s*(\S+)\s*$", text, flags=re.MULTILINE)
        for i in range(1, len(parts), 2):
            name, body = parts[i], parts[i + 1]
            # bỏ comment / dòng trống đầu block, giữ nguyên SQL
            lines = [ln for ln in body.splitlines() if not ln.lstrip().startswith("--")]
            sql = "\n".join(lines).strip().strip(";").strip()
            if sql:
                queries[name] = sql
    return queries


# ----------------------------------------------------------------------------- datasets
def find_database(api: Api) -> int:
    res = api.call("GET", "/api/v1/database/?q=" + urllib.parse.quote("(page_size:100)"))
    for db in res.get("result", []):
        if db.get("database_name") == DB_NAME:
            return db["id"]
    raise SystemExit(f"không thấy database '{DB_NAME}' trong Superset")


def list_datasets(api: Api) -> dict[str, int]:
    res = api.call("GET", "/api/v1/dataset/?q=" + urllib.parse.quote("(page_size:200)"))
    return {d["table_name"]: d["id"] for d in res.get("result", [])}


def upsert_dataset(api: Api, db_id: int, name: str, sql: str, existing: dict[str, int]) -> int:
    body = {
        "database": db_id,
        "schema": None,
        "table_name": name,
        "sql": sql,
        "owners": [1],
    }
    if name in existing:
        ds_id = existing[name]
        # PUT không nhận `database`/`schema` (immutable) — chỉ cập nhật SQL
        upd = {k: v for k, v in body.items() if k not in ("database", "schema")}
        api.call("PUT", f"/api/v1/dataset/{ds_id}", upd)
        return ds_id
    # Superset 4: POST vào collection phải có dấu / cuối, nếu không sẽ 308 -> trang HTML
    res = api.call("POST", "/api/v1/dataset/", body)
    return res["id"] if "id" in res else res["result"]["id"]


def dataset_columns(api: Api, ds_id: int) -> dict[str, dict]:
    q = urllib.parse.quote("(columns:!(column_name,type,is_dttm,groupby))")
    res = api.call("GET", f"/api/v1/dataset/{ds_id}?q={q}")
    cols = {c["column_name"]: c for c in res.get("result", {}).get("columns", [])}
    if not cols:
        raise RuntimeError(f"dataset {ds_id} chưa có cột (query lỗi?)")
    return cols


def metric(cols: dict[str, dict], column: str, agg: str = "SUM", label: str | None = None) -> dict:
    if column not in cols:
        raise RuntimeError(f"cột '{column}' không có trong dataset (có: {sorted(cols)[:12]})")
    c = cols[column]
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": column, "type": c.get("type"), "is_dttm": False},
        "aggregate": agg,
        "sqlExpression": None,
        "datatype": "NUMERIC",
        "isNew": False,
        "label": label or f"{agg}({column})",
        "optionName": f"metric_{column}_{agg.lower()}",
    }


# ----------------------------------------------------------------------------- charts
BASE_TS = {
    "datasource": None,  # điền sau: "<id>__table"
    "adhoc_filters": [],
    "row_limit": 10000,
    "time_range": "No filter",
    "granularity_sqla": None,
    "show_legend": True,
    "rich_tooltip": True,
    "y_axis_format": "SMART_NUMBER",
    "x_axis_time_format": "smart_date",
    "tooltipTimeFormat": "smart_date",
    "legendOrientation": "top",
    "legendType": "scroll",
    "zoomable": False,
}

CHARTS = [
    {
        "key": "kpi_works",
        "slice_name": "KPI · Tổng số công trình",
        "viz_type": "big_number_total",
        "dataset": "q1a_works_by_year_domain",
        "params": {"metric": ("works", "SUM"), "subheader": "Gold · pub_by_year_field", "y_axis_format": "SMART_NUMBER"},
    },
    {
        "key": "kpi_citations",
        "slice_name": "KPI · Tổng số trích dẫn",
        "viz_type": "big_number_total",
        "dataset": "q1a_works_by_year_domain",
        "params": {"metric": ("citations", "SUM"), "subheader": "Gold · pub_by_year_field", "y_axis_format": "SMART_NUMBER"},
    },
    {
        "key": "g1_year_domain",
        "slice_name": "G1 · Công trình theo năm × lĩnh vực",
        "viz_type": "echarts_timeseries_bar",
        "dataset": "q1a_works_by_year_domain",
        "params": {
            "x_axis": "publication_year",
            "groupby": ["domain_name"],
            "metrics": [("works", "SUM")],
            "stack": "Stack",
            "x_axis_title": "Năm công bố",
            "y_axis_title": "Số công trình",
            "x_axis_sort_asc": True,
        },
    },
    {
        "key": "g1_long_tail",
        "slice_name": "G1 · Đuôi dài trích dẫn (p50 / p90 / p99)",
        "viz_type": "echarts_timeseries_line",
        "dataset": "q1b_citation_long_tail",
        "params": {
            "x_axis": "publication_year",
            "groupby": [],
            "metrics": [("p50", "MAX"), ("p90", "MAX"), ("p99", "MAX")],
            "x_axis_title": "Năm công bố",
            "y_axis_title": "Trích dẫn / công trình",
            "x_axis_sort_asc": True,
        },
    },
    {
        "key": "g2_countries",
        "slice_name": "G2 · Top 30 quốc gia theo số công trình",
        "viz_type": "echarts_timeseries_bar",
        "dataset": "q2b_top_countries",
        "params": {
            "x_axis": "country_code",
            "groupby": [],
            "metrics": [("works", "SUM")],
            "x_axis_title": "Quốc gia",
            "y_axis_title": "Số công trình",
            "x_axis_sort_asc": False,
        },
    },
    {
        "key": "g3_emerging",
        "slice_name": "G3 · Xu hướng 5 chủ đề mới nổi",
        "viz_type": "echarts_timeseries_line",
        "dataset": "q3b_emerging_topic_trends",
        "params": {
            "x_axis": "publication_year",
            "groupby": ["topic_name"],
            "metrics": [("works_per_mille", "AVG")],
            "x_axis_title": "Năm công bố",
            "y_axis_title": "Công trình / 1.000",
            "x_axis_sort_asc": True,
        },
    },
    {
        "key": "g4_oa_year",
        "slice_name": "G4 · Tỷ trọng Open Access theo năm",
        "viz_type": "echarts_area",
        "dataset": "q4a_oa_status_by_year",
        "params": {
            "x_axis": "publication_year",
            "groupby": ["oa_status"],
            "metrics": [("works", "SUM")],
            "stack": "Stack",
            "x_axis_title": "Năm công bố",
            "y_axis_title": "Số công trình",
            "x_axis_sort_asc": True,
        },
    },
    {
        "key": "g4_sources",
        "slice_name": "G4 · Top tạp chí / nguồn",
        "viz_type": "table",
        "dataset": "q4c_top_sources",
        "params": {"raw": True, "row_limit": 25, "columns_hint": ["rank_by_works", "source_name", "source_type", "host_organization_name", "works", "citations", "mean_citations", "oa_pct", "is_in_doaj"]},
    },
    {
        "key": "g5_pairs",
        "slice_name": "G5 · Cặp viện hợp tác mạnh nhất",
        "viz_type": "table",
        "dataset": "q5a_top_institution_pairs",
        "params": {"raw": True, "row_limit": 25, "columns_hint": ["institution_a", "country_a", "institution_b", "country_b", "works", "first_year", "last_year"]},
    },
    {
        "key": "g5_degree",
        "slice_name": "G5 · Bậc liên kết của viện (top 25)",
        "viz_type": "table",
        "dataset": "q5b_institution_degree",
        "params": {"raw": True, "row_limit": 25, "columns_hint": ["rank_by_degree", "institution_name", "country_code", "institution_type", "degree", "weighted_degree"]},
    },
]


def chart_params(spec: dict, ds_id: int, cols: dict[str, dict]) -> dict:
    p = dict(BASE_TS)
    p["datasource"] = f"{ds_id}__table"
    p["viz_type"] = spec["viz_type"]
    sp = spec["params"]
    if "metric" in sp:
        col, agg = sp["metric"]
        p["metric"] = metric(cols, col, agg)
    if "metrics" in sp:
        p["metrics"] = [metric(cols, c, a) for c, a in sp["metrics"]]
    p["groupby"] = sp.get("groupby", [])
    if "x_axis" in sp:
        p["x_axis"] = sp["x_axis"]
    for k in ("stack", "x_axis_title", "y_axis_title", "x_axis_sort_asc", "subheader"):
        if k in sp:
            p[k] = sp[k]
    if sp.get("raw"):
        p["query_mode"] = "raw"
        p["all_columns"] = [c for c in sp["columns_hint"] if c in cols]
        p["order_by_cols"] = []
        p["row_limit"] = sp.get("row_limit", 25)
        p["server_pagination"] = False
    elif spec["viz_type"] == "big_number_total":
        p["time_range"] = "No filter"
    return p


def upsert_chart(api: Api, existing: dict[str, int], spec_name: str, body: dict) -> int:
    if spec_name in existing:
        cid = existing[spec_name]
        api.call("PUT", f"/api/v1/chart/{cid}", body)
        return cid
    res = api.call("POST", "/api/v1/chart/", body)
    return res["id"] if "id" in res else res["result"]["id"]


def list_charts(api: Api) -> dict[str, int]:
    res = api.call("GET", "/api/v1/chart/?q=" + urllib.parse.quote("(page_size:300)"))
    return {c["slice_name"]: c["id"] for c in res.get("result", [])}


# ----------------------------------------------------------------------------- dashboard
def build_position(chart_ids: list[int]) -> dict:
    # hàng 1: 2 KPI (rộng 6/12, thấp); các hàng sau: 2 biểu đồ (rộng 6/12)
    rows: list[list[tuple[int, int, int]]] = [[(chart_ids[0], 6, 26), (chart_ids[1], 6, 26)]]
    rest = chart_ids[2:]
    for i in range(0, len(rest), 2):
        pair = rest[i : i + 2]
        rows.append([(cid, 6, 50) for cid in pair])

    pos: dict[str, dict] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"], "parents": []},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
    }
    for r, row in enumerate(rows, start=1):
        row_id = f"ROW-{r}"
        pos["GRID_ID"]["children"].append(row_id)
        pos[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for cid, width, height in row:
            cid_str = f"CHART-{cid}"
            pos[row_id]["children"].append(cid_str)
            pos[cid_str] = {
                "type": "CHART",
                "id": cid_str,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {"chartId": cid, "width": width, "height": height, "sliceName": ""},
            }
    return pos


def link_charts_via_pod(slug: str) -> int:
    """Superset 4 KHÔNG tạo quan hệ dashboard_slices từ position_json; gắn bằng
    SQLAlchemy trong pod (idempotent). Chỉ dùng khi `kubectl` có trên máy chạy."""
    import shutil
    import subprocess
    import textwrap

    if not shutil.which("kubectl"):
        return -1
    code = textwrap.dedent(
        f"""
        from superset.app import create_app
        app = create_app()
        with app.app_context():
            from superset import db
            from superset.models.dashboard import Dashboard
            from superset.models.slice import Slice
            d = db.session.query(Dashboard).filter_by(slug="{slug}").one()
            ids = [s.id for s in db.session.query(Slice).order_by(Slice.id).all()]
            d.slices = db.session.query(Slice).filter(Slice.id.in_(ids)).all()
            db.session.commit()
            print(len(d.slices))
        """
    )
    r = subprocess.run(
        ["kubectl", "-n", "lake", "exec", "deploy/superset", "--", "python", "-c", code],
        capture_output=True,
        text=True,
    )
    if r.returncode != 0:
        print(r.stdout[-800:], r.stderr[-1200:], file=sys.stderr)
        return -1
    return int(r.stdout.strip().splitlines()[-1])


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://localhost:30888")
    ap.add_argument("--user", default="admin")
    ap.add_argument("--password", default="admin")
    ap.add_argument("--sql-dir", default=str(pathlib.Path(__file__).resolve().parents[2] / "sql" / "analytics" / "trino"))
    args = ap.parse_args()

    api = Api(args.base_url, args.user, args.password).login()
    print(f"→ đăng nhập {args.base_url} ok")

    db_id = find_database(api)
    queries = parse_queries(pathlib.Path(args.sql_dir))
    needed = {c["dataset"] for c in CHARTS}
    missing = needed - set(queries)
    if missing:
        raise SystemExit(f"thiếu query trong {args.sql_dir}: {sorted(missing)}")

    existing_ds = list_datasets(api)
    ds_ids: dict[str, int] = {}
    for name in sorted(needed):
        ds_ids[name] = upsert_dataset(api, db_id, name, queries[name], existing_ds)
        print(f"→ dataset {name} = {ds_ids[name]}")

    existing_charts = list_charts(api)
    chart_ids: list[int] = []
    for spec in CHARTS:
        ds_id = ds_ids[spec["dataset"]]
        cols = dataset_columns(api, ds_id)
        params = chart_params(spec, ds_id, cols)
        body = {
            "slice_name": spec["slice_name"],
            "datasource_id": ds_id,
            "datasource_type": "table",
            "viz_type": spec["viz_type"],
            "params": json.dumps(params),
            "owners": [1],
        }
        cid = upsert_chart(api, existing_charts, spec["slice_name"], body)
        chart_ids.append(cid)
        print(f"→ chart {spec['slice_name']} = {cid}")

    # dashboard
    res = api.call("GET", "/api/v1/dashboard/?q=" + urllib.parse.quote("(page_size:100)"))
    dash_id = next((d["id"] for d in res.get("result", []) if d.get("slug") == DASH_SLUG), None)
    body = {"dashboard_title": DASH_TITLE, "slug": DASH_SLUG, "published": True, "owners": [1]}
    if dash_id is None:
        created = api.call("POST", "/api/v1/dashboard/", body)
        dash_id = created["id"] if "id" in created else created["result"]["id"]
    else:
        api.call("PUT", f"/api/v1/dashboard/{dash_id}", body)

    pos = build_position(chart_ids)
    meta = {
        "timed_refresh_immune_slices": [],
        "expanded_slices": {},
        "refresh_frequency": 0,
        "default_filters": "{}",
        "color_scheme": "supersetColors",
        "label_colors": {},
    }
    api.call("PUT", f"/api/v1/dashboard/{dash_id}", {"position_json": json.dumps(pos), "json_metadata": json.dumps(meta)})

    linked = api.call("GET", f"/api/v1/dashboard/{dash_id}/charts")
    n = len(linked.get("result", []))
    if n == 0:
        print("→ position_json không tạo quan hệ dashboard↔chart; gắn trong pod Superset...")
        k = link_charts_via_pod(DASH_SLUG)
        if k >= 0:
            n = k
    print(f"→ dashboard {dash_id}: {n}/{len(chart_ids)} chart đã gắn")
    print(f"URL: {args.base_url.rstrip('/')}/superset/dashboard/{DASH_SLUG}/")
    if n == 0:
        print("CẢNH BÁO: chart vẫn chưa gắn vào dashboard.", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
