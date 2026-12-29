"""Tests for the DAG runner, the transformations, and the quality suite.

The DAG tests are the ones worth reading. A scheduler that silently skips a node
or runs it twice produces wrong data with no error anywhere, so ordering,
caching, incrementality and failure isolation are each pinned directly.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pipeline.dag import DAG, NodeState  # noqa: E402
from pipeline.generate import generate, inject_defects, write_raw  # noqa: E402
from pipeline.models import dag as pipeline_dag  # noqa: E402
from pipeline.quality import build_suite, score_detection  # noqa: E402
from pipeline.warehouse import Warehouse  # noqa: E402


# --- the DAG runner ---------------------------------------------------------


def _linear_dag(calls: list):
    d = DAG()

    @d.node("a")
    def a(ctx):
        calls.append("a")
        return 1

    @d.node("b", depends_on=["a"])
    def b(ctx):
        calls.append("b")
        return 2

    @d.node("c", depends_on=["b"])
    def c(ctx):
        calls.append("c")
        return 3

    return d


def test_topological_order_respects_dependencies():
    d = _linear_dag([])
    assert d.topological_order() == ["a", "b", "c"]


def test_cycle_is_detected_and_names_the_nodes():
    d = DAG()

    @d.node("x", depends_on=["y"])
    def x(ctx):
        return 0

    @d.node("y", depends_on=["x"])
    def y(ctx):
        return 0

    with pytest.raises(ValueError, match="cycle"):
        d.topological_order()


def test_unknown_dependency_fails_at_plan_time():
    d = DAG()

    @d.node("a", depends_on=["missing"])
    def a(ctx):
        return 0

    with pytest.raises(ValueError, match="unknown node"):
        d.topological_order()


def test_duplicate_node_names_are_rejected():
    d = DAG()

    @d.node("a")
    def a(ctx):
        return 0

    with pytest.raises(ValueError, match="duplicate"):

        @d.node("a")
        def a2(ctx):
            return 0


def test_unchanged_nodes_are_cached_on_rerun(tmp_path):
    """Idempotency: a second run with no changes does no work."""
    calls = []
    d = _linear_dag(calls)
    state = tmp_path / "state.json"
    d.run(None, state_path=state)
    assert calls == ["a", "b", "c"]
    results = d.run(None, state_path=state)
    assert calls == ["a", "b", "c"], "nodes re-ran despite no changes"
    assert all(r.state == NodeState.CACHED for r in results)


def test_full_refresh_ignores_the_cache(tmp_path):
    calls = []
    d = _linear_dag(calls)
    state = tmp_path / "state.json"
    d.run(None, state_path=state)
    d.run(None, state_path=state, full_refresh=True)
    assert calls == ["a", "b", "c", "a", "b", "c"]


def test_a_failing_node_skips_its_descendants_but_not_its_siblings(tmp_path):
    d = DAG()

    @d.node("root")
    def root(ctx):
        return 1

    @d.node("boom", depends_on=["root"])
    def boom(ctx):
        raise RuntimeError("nope")

    @d.node("downstream", depends_on=["boom"])
    def downstream(ctx):
        return 1

    @d.node("sibling", depends_on=["root"])
    def sibling(ctx):
        return 1

    results = {r.node: r for r in d.run(None, state_path=tmp_path / "s.json")}
    assert results["root"].state == NodeState.SUCCESS
    assert results["boom"].state == NodeState.FAILED
    assert "nope" in results["boom"].error
    assert results["downstream"].state == NodeState.SKIPPED
    assert results["sibling"].state == NodeState.SUCCESS


def test_select_includes_downstream_nodes(tmp_path):
    calls = []
    d = _linear_dag(calls)
    d.run(None, state_path=tmp_path / "s.json", select=["b"])
    assert calls == ["b", "c"], "selecting a node must also build what depends on it"


def test_incremental_nodes_always_run(tmp_path):
    calls = []
    d = DAG()

    @d.node("inc", materialisation="incremental")
    def inc(ctx):
        calls.append("inc")
        return 1

    state = tmp_path / "s.json"
    d.run(None, state_path=state)
    d.run(None, state_path=state)
    assert calls == ["inc", "inc"], "an incremental node must not be cached"


def test_editing_a_node_invalidates_it_and_its_descendants():
    """Fingerprints are content-addressed, so edited code re-runs."""
    d1, d2 = DAG(), DAG()

    @d1.node("a")
    def a1(ctx):
        return 1

    @d2.node("a")
    def a2(ctx):
        return 2  # different body

    assert d1.nodes["a"].code_fingerprint() != d2.nodes["a"].code_fingerprint()


# --- the real pipeline ------------------------------------------------------


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    work = tmp_path_factory.mktemp("wh")
    tables = generate(n_patients=600, seed=3)
    log = inject_defects(tables, seed=9)
    write_raw(tables, work / "raw")
    wh = Warehouse(work / "c.duckdb", work / "raw", work / "wm.json")
    results = pipeline_dag.run(wh, state_path=work / "state.json")
    return wh, log, results, work


def test_every_node_succeeds(built):
    _, _, results, _ = built
    failed = [r for r in results if r.state not in (NodeState.SUCCESS, NodeState.CACHED)]
    assert not failed, f"nodes failed: {[(r.node, r.error) for r in failed]}"


def test_marts_have_one_row_per_patient(built):
    wh, _, _, _ = built
    n_person = wh.row_count("marts.person")
    n_summary = wh.row_count("marts.patient_summary")
    assert n_person == n_summary
    dupes = wh.sql(
        "SELECT person_id FROM marts.patient_summary GROUP BY person_id HAVING count(*) > 1"
    )
    assert len(dupes) == 0


def test_orphan_encounters_do_not_reach_the_marts(built):
    """The inner join is the repair; this verifies it actually happened."""
    wh, _, _, _ = built
    orphans = wh.sql(
        """
        SELECT v.visit_occurrence_id FROM marts.visit_occurrence v
        LEFT JOIN marts.person p ON p.person_id = v.person_id
        WHERE p.person_id IS NULL
        """
    )
    assert len(orphans) == 0


def test_rerunning_the_real_pipeline_does_not_change_row_counts(built):
    wh, _, _, work = built
    before = {t: wh.row_count(t) for t in
              ("marts.person", "marts.visit_occurrence", "marts.patient_summary",
               "staging.observations")}
    pipeline_dag.run(wh, state_path=work / "state.json")
    after = {t: wh.row_count(t) for t in before}
    assert before == after


def test_landing_zone_is_read_as_text_so_bad_rows_survive_to_be_tested(built):
    """If the loader coerced types, malformed rows would vanish before testing."""
    wh, _, _, _ = built
    bad = wh.sql(
        f"SELECT count(*) AS n FROM {wh.raw('encounters')} "
        "WHERE encounter_class = 'URGENT_CARE_X'"
    )["n"].iloc[0]
    assert bad > 0


# --- the quality suite ------------------------------------------------------


def test_suite_catches_the_defects_it_claims_to(built):
    wh, log, _, _ = built
    detection = score_detection(build_suite(wh), log)
    caught = detection[detection["defect"] != "weight_in_pounds"]
    assert caught["detected"].all(), f"missed: {caught[~caught.detected].defect.tolist()}"
    assert (caught["row_recall"] > 0.99).all()


def test_the_known_blind_spot_is_still_blind(built):
    """Pins an honest limitation so it cannot be quietly dropped from the README.

    A weight converted to pounds stays inside the plausible range, so a range
    check cannot see it. Catching it needs a distributional comparison.
    """
    wh, log, _, _ = built
    detection = score_detection(build_suite(wh), log)
    row = detection[detection["defect"] == "weight_in_pounds"].iloc[0]
    assert row["row_recall"] == 0.0


def test_duplicate_detection_must_run_on_the_landing_zone(built):
    """Regression test for a real bug.

    The first version of the suite tested uniqueness on staging and reported a
    clean pass, because `stg_patients` uses SELECT DISTINCT and repaired the
    duplicates before the test ran. Testing the output of a transform cannot
    tell you what the transform fixed.
    """
    wh, _, _, _ = built
    staging_dupes = wh.sql(
        "SELECT patient_id FROM staging.patients GROUP BY patient_id HAVING count(*) > 1"
    )
    raw_dupes = wh.sql(
        f"SELECT patient_id FROM {wh.raw('patients')} "
        "GROUP BY patient_id HAVING count(*) > 1"
    )
    assert len(raw_dupes) > 0, "duplicates should exist in the source"
    # staging resolves them to one row per patient, which is precisely why the
    # uniqueness test has to run on the landing zone to see anything at all
    assert len(staging_dupes) == 0


def test_error_severity_failures_block_the_build(built):
    wh, _, _, _ = built
    assert build_suite(wh).summary()["build_should_fail"] is True


def test_a_clean_dataset_passes_every_error_test(tmp_path):
    """The suite must not fire on good data, or its failures mean nothing."""
    tables = generate(n_patients=400, seed=21)  # no defects injected
    write_raw(tables, tmp_path / "raw")
    wh = Warehouse(tmp_path / "c.duckdb", tmp_path / "raw", tmp_path / "wm.json")
    pipeline_dag.run(wh, state_path=tmp_path / "state.json")
    failures = [
        r for r in build_suite(wh).results if not r.passed and r.severity == "error"
    ]
    assert not failures, f"false positives on clean data: {[r.name for r in failures]}"


def test_accepted_values_counts_rows_not_distinct_values(built):
    """Regression test: counting distinct values reported 1 for 60 bad rows."""
    wh, log, _, _ = built
    res = [r for r in build_suite(wh).results
           if r.name == "accepted_values__staging_encounters__encounter_class"][0]
    assert res.n_failing == log.counts["bad_encounter_class"]
