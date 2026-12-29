#!/usr/bin/env python3
"""Generate raw data, run the DAG, run the quality suite, score detection."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import pandas as pd  # noqa: E402

from pipeline.dag import results_table  # noqa: E402
from pipeline.generate import generate, inject_defects, write_raw  # noqa: E402
from pipeline.models import dag  # noqa: E402
from pipeline.quality import build_suite, score_detection  # noqa: E402
from pipeline.warehouse import Warehouse  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--patients", type=int, default=4000)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--workdir", type=Path, default=ROOT / "warehouse")
    ap.add_argument("--outdir", type=Path, default=ROOT / "results")
    ap.add_argument("--no-defects", action="store_true")
    ap.add_argument("--full-refresh", action="store_true")
    ap.add_argument("--skip-generate", action="store_true")
    args = ap.parse_args()

    pd.set_option("display.width", 200)
    args.outdir.mkdir(parents=True, exist_ok=True)
    raw_dir = args.workdir / "raw"

    # --- 1. landing zone --------------------------------------------------
    defect_log = None
    if not args.skip_generate:
        print(f"[1] Generating {args.patients:,} synthetic patients ...")
        tables = generate(n_patients=args.patients, seed=args.seed)
        if not args.no_defects:
            defect_log = inject_defects(tables, seed=args.seed + 4)
            print(f"    injected {sum(defect_log.counts.values())} defective rows "
                  f"across {len(defect_log.counts)} classes")
        write_raw(tables, raw_dir)
        for name, df in tables.items():
            print(f"    {name:14s} {len(df):>7,} rows")

    # --- 2. run the DAG ---------------------------------------------------
    print("\n[2] Running the transformation DAG")
    print(f"    execution order: {' -> '.join(dag.topological_order())}")
    wh = Warehouse(
        db_path=args.workdir / "clinical.duckdb",
        raw_dir=raw_dir,
        watermark_path=args.workdir / "watermarks.json",
    )
    results = dag.run(wh, state_path=args.workdir / "dag_state.json",
                      full_refresh=args.full_refresh)
    rt = results_table(results)
    rt.to_csv(args.outdir / "dag_run.csv", index=False)
    print(rt.to_string(index=False))

    # --- 3. idempotency check --------------------------------------------
    print("\n[3] Re-running with no source changes (idempotency)")
    before = {t: wh.row_count(t) for t in
              ("marts.person", "marts.visit_occurrence", "marts.patient_summary",
               "staging.observations")}
    results2 = dag.run(wh, state_path=args.workdir / "dag_state.json")
    rt2 = results_table(results2)
    after = {t: wh.row_count(t) for t in before}
    n_cached = int((rt2.state == "CACHED").sum())
    print(f"    {n_cached}/{len(rt2)} nodes served from cache")
    print(f"    row counts unchanged: {before == after}")
    if before != after:
        print(f"    BEFORE {before}\n    AFTER  {after}")
    rt2.to_csv(args.outdir / "dag_rerun.csv", index=False)

    # --- 4. quality suite -------------------------------------------------
    print("\n[4] Data quality suite (staging layer)")
    suite = build_suite(wh)
    qf = suite.to_frame()
    qf.to_csv(args.outdir / "quality_tests.csv", index=False)
    print(qf.to_string(index=False))
    summ = suite.summary()
    print(f"\n    {summ['n_passed']}/{summ['n_tests']} tests passed, "
          f"{summ['n_failed_error']} errors, {summ['n_failed_warn']} warnings, "
          f"{summ['total_failing_rows']:,} failing rows")
    print(f"    build_should_fail = {summ['build_should_fail']}")

    # --- 5. score detection against the injected truth --------------------
    detection = None
    if defect_log is not None:
        print("\n[5] Detection against injected defects")
        detection = score_detection(suite, defect_log)
        detection.to_csv(args.outdir / "defect_detection.csv", index=False)
        print(detection.to_string(index=False))
        recall = detection["detected"].mean()
        print(f"\n    defect classes detected: "
              f"{int(detection['detected'].sum())}/{len(detection)} ({recall:.1%})")

    # --- 6. marts ---------------------------------------------------------
    print("\n[6] Analytics marts")
    counts = {}
    for t in ("marts.person", "marts.visit_occurrence", "marts.condition_occurrence",
              "marts.drug_exposure", "marts.measurement", "marts.patient_summary",
              "marts.condition_prevalence"):
        counts[t] = wh.row_count(t)
        print(f"    {t:32s} {counts[t]:>8,} rows")
    prev = wh.sql("SELECT * FROM marts.condition_prevalence ORDER BY n_patients DESC")
    prev.to_csv(args.outdir / "condition_prevalence.csv", index=False)
    print()
    print(prev.to_string(index=False))

    summary = {
        "dag_nodes": len(dag.nodes),
        "execution_order": dag.topological_order(),
        "quality": summ,
        "mart_row_counts": counts,
        "idempotent": before == after,
        "nodes_cached_on_rerun": n_cached,
    }
    if detection is not None:
        summary["defect_detection"] = detection.to_dict(orient="records")
        summary["defect_class_recall"] = float(detection["detected"].mean())
    (args.outdir / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    wh.close()
    print(f"\nwrote {args.outdir}")


if __name__ == "__main__":
    main()
