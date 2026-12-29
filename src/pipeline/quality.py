"""Data quality tests, in the dbt-test idiom, scored against injected defects.

Five generic test types (``not_null``, ``unique``, ``accepted_values``,
``relationships``, ``freshness``) plus SQL-expression tests, each returning the
offending rows rather than a boolean, because "47 rows failed" is actionable and
"FAILED" is not.

Every test runs against the **staging** layer. That is deliberate: the mart
layer inner-joins to ``person``, which silently drops orphan rows, so a
referential-integrity test there would always pass while the data loss happened
upstream. Testing after the join measures the join, not the data.

The suite is scored: `generate.inject_defects` records exactly which rows it
broke, so detection recall is a measurement. A quality suite nobody has
measured is a quality suite nobody knows the sensitivity of.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

import pandas as pd

Severity = Literal["error", "warn"]


@dataclass
class TestResult:
    name: str
    test_type: str
    table: str
    column: str | None
    passed: bool
    n_failing: int
    severity: Severity
    sample: list
    description: str = ""
    # Retained so detection can be scored at row granularity rather than by
    # whether the test merely failed. Not serialised into the results table.
    failing: "pd.DataFrame | None" = None


class QualitySuite:
    def __init__(self, wh):
        self.wh = wh
        self.results: list[TestResult] = []

    # -- generic tests ---------------------------------------------------

    def not_null(self, table: str, column: str, severity: Severity = "error", desc=""):
        df = self.wh.sql(
            f"SELECT * FROM {table} WHERE {column} IS NULL OR trim(CAST({column} AS VARCHAR)) = ''"
        )
        return self._record("not_null", table, column, df, severity, desc)

    def unique(self, table: str, column: str, severity: Severity = "error", desc=""):
        df = self.wh.sql(
            f"SELECT {column}, count(*) AS n FROM {table} "
            f"GROUP BY {column} HAVING count(*) > 1"
        )
        return self._record("unique", table, column, df, severity, desc)

    def accepted_values(self, table: str, column: str, values: list[str],
                        severity: Severity = "error", desc=""):
        """Rows whose value is outside the vocabulary.

        Counts **rows**, not distinct offending values. Counting distinct values
        reports "1" when sixty rows share one bad code, which is not comparable
        with every other test in the suite and badly understates the blast
        radius. The distinct values still appear in the sample.
        """
        quoted = ", ".join(f"'{v}'" for v in values)
        # Select the whole row, not just the offending column: the row's key is
        # what makes a failure traceable back to a record, and what lets
        # detection be scored per row.
        df = self.wh.sql(
            f"SELECT * FROM {table} "
            f"WHERE {column} IS NOT NULL AND {column} NOT IN ({quoted})"
        )
        return self._record("accepted_values", table, column, df, severity, desc)

    def relationships(self, table: str, column: str, to_table: str, to_column: str,
                      severity: Severity = "error", desc=""):
        df = self.wh.sql(
            f"""
            SELECT t.* FROM {table} t
            LEFT JOIN {to_table} r ON r.{to_column} = t.{column}
            WHERE t.{column} IS NOT NULL AND r.{to_column} IS NULL
            """
        )
        return self._record("relationships", table, column, df, severity, desc)

    def freshness(self, table: str, column: str, as_of: str, max_age_days: int,
                  severity: Severity = "warn", desc=""):
        """Is the newest row recent enough relative to a reference date?"""
        newest = self.wh.sql(f"SELECT max({column}) AS m FROM {table}")["m"].iloc[0]
        age = (pd.Timestamp(as_of) - pd.Timestamp(newest)).days if newest is not None else 10**6
        failing = pd.DataFrame([{"newest": newest, "age_days": age}]) if age > max_age_days \
            else pd.DataFrame()
        return self._record("freshness", table, column, failing, severity,
                            desc or f"newest row within {max_age_days} days of {as_of}")

    def expression(self, name: str, table: str, where_failing: str,
                   severity: Severity = "error", desc="", column: str | None = None,
                   select: str = "*"):
        """Rows matching ``where_failing`` are failures."""
        df = self.wh.sql(f"SELECT {select} FROM {table} WHERE {where_failing}")
        return self._record(name, table, column, df, severity, desc)

    # -- bookkeeping -----------------------------------------------------

    def _record(self, test_type, table, column, failing: pd.DataFrame,
                severity: Severity, desc: str):
        n = len(failing)
        name = f"{test_type}__{table.replace('.', '_')}" + (f"__{column}" if column else "")
        sample = failing.head(5).to_dict("records") if n else []
        res = TestResult(name, test_type, table, column, n == 0, n, severity, sample,
                         desc, failing)
        self.results.append(res)
        return res

    def to_frame(self) -> pd.DataFrame:
        return pd.DataFrame([{
            "test": r.name, "type": r.test_type, "table": r.table,
            "column": r.column, "passed": r.passed, "n_failing": r.n_failing,
            "severity": r.severity, "description": r.description,
        } for r in self.results])

    def summary(self) -> dict:
        errors = [r for r in self.results if not r.passed and r.severity == "error"]
        warns = [r for r in self.results if not r.passed and r.severity == "warn"]
        return {
            "n_tests": len(self.results),
            "n_passed": sum(r.passed for r in self.results),
            "n_failed_error": len(errors),
            "n_failed_warn": len(warns),
            "total_failing_rows": sum(r.n_failing for r in self.results),
            "build_should_fail": bool(errors),
        }


def build_suite(wh, as_of: str = "2021-12-31") -> QualitySuite:
    """The suite, run against staging where the defects are still visible."""
    s = QualitySuite(wh)

    # --- landing zone ---
    # These run on the raw CSV, before any transformation. The first version of
    # this suite tested uniqueness only on staging and reported a clean pass
    # while 25 duplicate patient rows sat in the source: `stg_patients` uses
    # SELECT DISTINCT, which repaired them before the test could see them.
    # Measuring the transform's output cannot tell you what the transform fixed.
    #
    # It matters because DISTINCT only collapses *identical* rows. A duplicate
    # key with conflicting values survives it and double-counts every per-patient
    # aggregate downstream, which is why both tests below exist.
    raw_patients = wh.raw("patients")
    dup_rows = wh.sql(
        f"SELECT patient_id, count(*) n FROM {raw_patients} "
        f"GROUP BY patient_id HAVING count(*) > 1"
    )
    s._record("unique", "raw.patients", "patient_id", dup_rows, "error",
              "duplicate patient rows in the landing zone, before DISTINCT hides them")
    conflicting = wh.sql(
        f"""
        SELECT patient_id FROM (
            SELECT patient_id, count(DISTINCT
                   COALESCE(gender,'') || '|' || COALESCE(birthdate,'') || '|' ||
                   COALESCE(race,'') || '|' || COALESCE(state,'')) AS variants
            FROM {raw_patients} GROUP BY patient_id
        ) WHERE variants > 1
        """
    )
    s._record("conflicting_duplicate", "raw.patients", "patient_id", conflicting, "error",
              "same patient_id with differing attributes; SELECT DISTINCT cannot repair this")

    # --- patients ---
    s.not_null("staging.patients", "patient_id")
    s.not_null("staging.patients", "gender",
               desc="gender is required for stratified reporting")
    s.unique("staging.patients", "patient_id",
             desc="one row per patient; duplicates double-count every aggregate")
    s.accepted_values("staging.patients", "gender", ["M", "F"])
    s.accepted_values("staging.patients", "marital_status", ["M", "S", "D", "W"],
                      severity="warn")
    s.expression("death_before_birth", "staging.patients",
                 "death_date IS NOT NULL AND death_date < birth_date",
                 desc="a death date preceding birth is unrecoverable, not fixable")

    # --- encounters ---
    s.not_null("staging.encounters", "encounter_id")
    s.unique("staging.encounters", "encounter_id")
    s.accepted_values("staging.encounters", "encounter_class",
                      ["ambulatory", "emergency", "inpatient", "wellness"])
    s.relationships("staging.encounters", "patient_id", "staging.patients", "patient_id",
                    desc="every encounter must belong to a known patient")
    s.expression("negative_cost", "staging.encounters", "base_cost < 0",
                 column="base_cost", desc="cost cannot be negative")
    s.expression("stop_before_start", "staging.encounters", "end_ts < start_ts",
                 column="end_ts", desc="an encounter cannot end before it starts")
    s.expression("implausible_length_of_stay", "staging.encounters",
                 "length_of_stay_days > 365", column="length_of_stay_days",
                 severity="warn")

    # --- conditions and medications ---
    s.not_null("staging.conditions", "condition_code")
    s.relationships("staging.conditions", "patient_id", "staging.patients", "patient_id")
    s.relationships("staging.medications", "patient_id", "staging.patients", "patient_id")

    # --- observations ---
    s.not_null("staging.observations", "value_as_number")
    s.relationships("staging.observations", "patient_id", "staging.patients", "patient_id")
    # Physiological plausibility, per measurement. Ranges are generous: the aim
    # is to catch unit errors and decimal slips, not to flag genuine outliers.
    s.expression(
        "observation_out_of_range", "staging.observations",
        """
        (measurement_name = 'Body Height'               AND (value_as_number < 50 OR value_as_number > 230))
     OR (measurement_name = 'Body Weight'               AND (value_as_number < 2  OR value_as_number > 300))
     OR (measurement_name = 'Systolic Blood Pressure'   AND (value_as_number < 50 OR value_as_number > 260))
     OR (measurement_name = 'Diastolic Blood Pressure'  AND (value_as_number < 25 OR value_as_number > 160))
     OR (measurement_name = 'Glucose'                   AND (value_as_number < 20 OR value_as_number > 900))
     OR (measurement_name = 'Hemoglobin A1c'            AND (value_as_number < 2  OR value_as_number > 20))
        """,
        column="value_as_number",
        desc="physiologically impossible values, usually a unit or decimal error",
    )
    s.freshness("staging.observations", "observed_on", as_of=as_of, max_age_days=400)

    return s


# -------------------------------------------------------------- scoring


DEFECT_TO_TEST = {
    "null_gender": ["not_null__staging_patients__gender"],
    "duplicate_patient": ["unique__raw_patients__patient_id"],
    "conflicting_duplicate_patient": ["conflicting_duplicate__raw_patients__patient_id"],
    "bad_encounter_class": ["accepted_values__staging_encounters__encounter_class"],
    "orphan_encounter": ["relationships__staging_encounters__patient_id"],
    "out_of_range_observation": ["observation_out_of_range__staging_observations__value_as_number"],
    "negative_cost": ["negative_cost__staging_encounters__base_cost"],
    "stop_before_start": ["stop_before_start__staging_encounters__end_ts"],
    "weight_in_pounds": ["observation_out_of_range__staging_observations__value_as_number"],
}


def score_detection(suite: QualitySuite, defect_log) -> pd.DataFrame:
    """Row-level recall per defect class: which injected rows were actually caught.

    Scoring by "did the mapped test fail at all" is not good enough, and the
    reason is ``weight_in_pounds``. That defect shares the range test with
    ``out_of_range_observation``, so a test-level score marks it detected
    because *some* row failed. In fact 80 kg recorded as 176 lb is a perfectly
    plausible body weight, and only the heaviest conversions cross the range
    bound. Intersecting the flagged row identifiers with the injected ones
    reports the truth: the suite is nearly blind to that defect.

    This is the general lesson. A quality suite scored at test granularity
    flatters itself; scored at row granularity it tells you its sensitivity.
    """
    by_name = {r.name: r for r in suite.results}
    rows = []
    for defect, n_injected in sorted(defect_log.counts.items()):
        tests = DEFECT_TO_TEST.get(defect, [])
        injected_ids = set(map(str, defect_log.ids.get(defect, [])))
        flagged_ids: set[str] = set()
        n_flagged = 0
        for t in tests:
            r = by_name.get(t)
            if r is None:
                continue
            n_flagged += r.n_failing
            flagged_ids |= _identifiers(r)
        caught = injected_ids & flagged_ids
        rows.append({
            "defect": defect,
            "n_injected": n_injected,
            "tests": ", ".join(tests) or "(none)",
            "n_rows_flagged_by_test": n_flagged,
            "n_injected_rows_caught": len(caught),
            "row_recall": len(caught) / n_injected if n_injected else float("nan"),
            "detected": len(caught) > 0,
        })
    return pd.DataFrame(rows).reset_index(drop=True)


def _identifiers(result: TestResult) -> set[str]:
    """Identifiers of the rows a test flagged, matching the defect log's keys."""
    df = result.failing
    if df is None or len(df) == 0:
        return set()
    if "encounter_id" in df.columns and "measurement_code" in df.columns:
        return set(df["encounter_id"].astype(str) + "|" + df["measurement_code"].astype(str))
    for col in ("encounter_id", "patient_id"):
        if col in df.columns:
            return set(df[col].astype(str))
    return set(df.iloc[:, 0].astype(str))
