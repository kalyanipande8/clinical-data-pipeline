# dbt reference models — authored, not executed

These files show how the transformations in `src/pipeline/models.py` map onto
dbt. **Nothing in this repository runs them.** They are here so the mapping is
explicit rather than implied, and so the choice to hand-roll the runner is
legible as a choice.

The executed pipeline is `src/pipeline/dag.py` plus `src/pipeline/models.py`.
It implements the parts of dbt that matter for this project — layered models,
dependency resolution, incremental materialisation, generic tests — directly,
because wrapping dbt would demonstrate configuration rather than understanding
of what it does.

Were this to move to dbt, the mapping is one-to-one:

| This repo | dbt |
|---|---|
| `@dag.node(...)` | a model `.sql` file |
| `depends_on=[...]` | `{{ ref('...') }}` |
| `materialisation="incremental"` | `{{ config(materialized='incremental') }}` |
| `wh.get_watermark(...)` | `{% if is_incremental() %}` block |
| `QualitySuite.not_null` etc. | `tests:` in `schema.yml` |
| `DAG.run(select=[...])` | `dbt run --select` |
| `dag_state.json` fingerprints | dbt's `state:` / `--defer` |

What dbt gives that this does not: a real compilation step with Jinja, docs
generation, snapshots, package management, and an ecosystem of tested macros.
What this gives that a dbt wrapper would not: the scheduling logic is visible
and tested.
