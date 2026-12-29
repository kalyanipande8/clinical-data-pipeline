"""Authored for reference. Not executed by this repository.

The Dagster equivalent of src/pipeline/dag.py. Shown to make the mapping
explicit: Dagster's asset graph resolves dependencies from function
signatures, which is the same topological ordering implemented by hand in
``DAG.topological_order``.

Running this would require `pip install dagster dagster-duckdb`, which this
repository deliberately does not depend on.
"""

from dagster import (  # type: ignore  # noqa: F401  (reference only)
    AssetExecutionContext,
    Definitions,
    ScheduleDefinition,
    asset,
    define_asset_job,
)


@asset(group_name="staging")
def stg_patients(context: AssetExecutionContext) -> int:
    """Typed, deduplicated patients. Mirrors models.stg_patients."""
    raise NotImplementedError("reference only; see src/pipeline/models.py")


@asset(group_name="staging")
def stg_encounters(context: AssetExecutionContext) -> int:
    raise NotImplementedError("reference only; see src/pipeline/models.py")


@asset(group_name="marts", deps=[stg_patients])
def person(context: AssetExecutionContext) -> int:
    raise NotImplementedError("reference only; see src/pipeline/models.py")


@asset(group_name="marts", deps=[stg_encounters, person])
def visit_occurrence(context: AssetExecutionContext) -> int:
    raise NotImplementedError("reference only; see src/pipeline/models.py")


nightly = ScheduleDefinition(
    job=define_asset_job("clinical_pipeline", selection="*"),
    cron_schedule="0 2 * * *",
)

defs = Definitions(
    assets=[stg_patients, stg_encounters, person, visit_occurrence],
    schedules=[nightly],
)
