# Benchmark results

Written by `openalex-bench` (harness: `src/openalex_lake/bench/`, docs: `docs/ETL_ANALYTICS_BENCHMARKS.md` section 5).

```
benchmarks/
├── results/<tier>/          # official runs on the K3s cluster (Day 5-6): runs.csv, runs.jsonl, plans/, skew_profile.json
└── results-dev/<tier>/      # dry runs (local[*] in one VM) that only validate the harness — not for the report
```

- `runs.csv` — one row per execution (warm-up rows have `is_warmup=True`; exclude them from statistics).
- `runs.jsonl` — same rows plus nested details (Iceberg scan metrics, layout storage stats).
- `plans/<experiment>.<workload>.<variant>.txt` — `EXPLAIN FORMATTED` before execution + final (AQE) plan from the Spark UI.
- `skew_profile.json` — hot keys and expected per-task pair load for E3 (`openalex-bench skew-profile`).
- The same rows (and the final plans) are appended to the Iceberg table `lake.bench.runs` when the catalog is reachable.
