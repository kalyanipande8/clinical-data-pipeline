"""Streamlit dashboard over the analytics marts.

    streamlit run app.py

Reads the DuckDB warehouse produced by `scripts/run_pipeline.py`. Opens the
connection read-only so the dashboard can never modify the warehouse, and so it
can be viewed while a pipeline run holds the file.

The data-quality page is deliberately the first thing offered. A dashboard that
shows only the numbers invites people to trust them; one that shows the quality
suite's verdict alongside tells them whether they should.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent
DB = ROOT / "warehouse" / "clinical.duckdb"
RESULTS = ROOT / "results"

st.set_page_config(page_title="Clinical data warehouse", layout="wide")


@st.cache_resource
def connect():
    if not DB.exists():
        return None
    return duckdb.connect(str(DB), read_only=True)


@st.cache_data
def q(sql: str) -> pd.DataFrame:
    con = connect()
    return con.execute(sql).df() if con is not None else pd.DataFrame()


def load_csv(name: str) -> pd.DataFrame:
    p = RESULTS / name
    return pd.read_csv(p) if p.exists() else pd.DataFrame()


con = connect()
if con is None:
    st.error("No warehouse found. Run `python scripts/run_pipeline.py` first.")
    st.stop()

st.title("Clinical data warehouse")
st.caption(
    "Synthetic EHR landed, transformed into an OMOP-shaped analytics schema, "
    "and tested. Every figure below comes from `marts.*` in DuckDB."
)

page = st.sidebar.radio(
    "View", ["Data quality", "Cohort overview", "Conditions", "Pipeline run"]
)

# ---------------------------------------------------------------- quality
if page == "Data quality":
    st.header("Data quality")
    tests = load_csv("quality_tests.csv")
    if tests.empty:
        st.warning("No quality results. Run the pipeline.")
    else:
        failed = tests[~tests["passed"]]
        errors = failed[failed["severity"] == "error"]
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Tests", len(tests))
        c2.metric("Passed", int(tests["passed"].sum()))
        c3.metric("Failing (error)", len(errors),
                  delta=None if errors.empty else "build blocked", delta_color="inverse")
        c4.metric("Failing rows", int(tests["n_failing"].sum()))

        if not errors.empty:
            st.error(
                f"{len(errors)} error-severity tests failed. In a scheduled run this "
                "blocks publication of the marts."
            )
        st.subheader("All tests")
        st.dataframe(
            tests[["test", "type", "table", "column", "passed", "n_failing",
                   "severity", "description"]],
            use_container_width=True, hide_index=True,
        )

        detection = load_csv("defect_detection.csv")
        if not detection.empty:
            st.subheader("Suite sensitivity, scored against injected defects")
            st.caption(
                "Defects are injected with known row identifiers, so recall is "
                "measured per row rather than assumed. `weight_in_pounds` is the "
                "suite's known blind spot: a weight converted to pounds stays "
                "inside the plausible range, so no range check can see it."
            )
            st.dataframe(detection, use_container_width=True, hide_index=True)

# ---------------------------------------------------------------- cohort
elif page == "Cohort overview":
    st.header("Cohort overview")
    summary = q("SELECT * FROM marts.patient_summary")

    states = sorted(summary["state"].dropna().unique())
    sel_states = st.sidebar.multiselect("State", states, default=states)
    age_lo, age_hi = st.sidebar.slider("Age", 0, 100, (0, 100))
    view = summary[
        summary["state"].isin(sel_states)
        & summary["age_years"].between(age_lo, age_hi)
    ]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Patients", f"{len(view):,}")
    c2.metric("Visits", f"{int(view['n_visits'].sum()):,}")
    c3.metric("Median age", f"{view['age_years'].median():.0f}")
    c4.metric("Total cost", f"${view['total_cost'].sum():,.0f}")

    left, right = st.columns(2)
    with left:
        st.subheader("Visits per patient")
        st.bar_chart(view["n_visits"].value_counts().sort_index())
    with right:
        st.subheader("Age distribution")
        bins = pd.cut(view["age_years"], bins=range(0, 105, 10))
        st.bar_chart(bins.value_counts().sort_index().rename(lambda x: str(x)))

    st.subheader("Patients")
    st.dataframe(view.head(500), use_container_width=True, hide_index=True)

# ------------------------------------------------------------ conditions
elif page == "Conditions":
    st.header("Condition prevalence")
    prev = q("SELECT * FROM marts.condition_prevalence ORDER BY n_patients DESC")
    st.bar_chart(prev.set_index("condition_name")["prevalence"])
    st.dataframe(prev, use_container_width=True, hide_index=True)

    st.subheader("Cost and utilisation by condition")
    st.dataframe(
        q(
            """
            SELECT c.condition_name,
                   count(DISTINCT c.person_id)        AS n_patients,
                   round(avg(s.n_visits), 2)          AS mean_visits,
                   round(avg(s.total_cost), 2)        AS mean_cost,
                   round(avg(s.age_years), 1)         AS mean_age
            FROM marts.condition_occurrence c
            JOIN marts.patient_summary s ON s.person_id = c.person_id
            GROUP BY c.condition_name
            ORDER BY n_patients DESC
            """
        ),
        use_container_width=True, hide_index=True,
    )

# ---------------------------------------------------------------- run log
else:
    st.header("Pipeline run")
    run = load_csv("dag_run.csv")
    rerun = load_csv("dag_rerun.csv")
    if run.empty:
        st.warning("No run log found.")
    else:
        st.subheader("First run")
        st.dataframe(run, use_container_width=True, hide_index=True)
        if not rerun.empty:
            cached = int((rerun["state"] == "CACHED").sum())
            st.subheader("Re-run with no source changes")
            st.metric("Nodes served from cache", f"{cached}/{len(rerun)}")
            st.caption(
                "The incremental node always re-runs: new source rows change its "
                "output without changing any code fingerprint."
            )
            st.dataframe(rerun, use_container_width=True, hide_index=True)

    st.subheader("Table sizes")
    st.dataframe(
        q(
            """
            SELECT table_schema, table_name, estimated_size AS approx_rows
            FROM duckdb_tables()
            ORDER BY table_schema, table_name
            """
        ),
        use_container_width=True, hide_index=True,
    )
