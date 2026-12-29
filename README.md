# A clinical data pipeline, with the quality suite scored against known defects

Synthetic EHR records land as raw CSV, get transformed into an OMOP-shaped
analytics schema in DuckDB by a **real dependency-resolving DAG runner**, and
are tested by a quality suite whose sensitivity is **measured** rather than
assumed.

Defects are injected with known row identifiers, so "the tests pass" is replaced
by "the tests catch 8 of 9 defect classes, and here is the one they miss and
why".

```bash
pip install -r requirements.txt
python scripts/run_pipeline.py              # generate, transform, test, score
python scripts/run_pipeline.py --full-refresh
streamlit run app.py                        # dashboard over the marts
pytest -q
```

## The pipeline

12 nodes, ordered by dependency resolution rather than by hand:

```
stg_conditions, stg_encounters, stg_medications, stg_observations, stg_patients
  -> person
     -> condition_occurrence, drug_exposure, measurement, visit_occurrence
        -> patient_summary -> condition_prevalence
```

| Layer | Rows |
|---|---:|
| `staging.encounters` | 18,264 |
| `staging.observations` | 36,162 |
| `marts.person` | 4,000 |
| `marts.visit_occurrence` | 18,229 |
| `marts.patient_summary` | 4,000 |

`visit_occurrence` is 35 rows smaller than `staging.encounters`: those are the
injected orphan encounters, dropped by the inner join to `person`.

The marts use OMOP Common Data Model naming (`person`, `visit_occurrence`,
`condition_occurrence`, `drug_exposure`, `measurement`). They are
**OMOP-shaped, not OMOP-conformant** — real OMOP requires mapping every source
code to standard concept IDs through the Athena vocabulary, which is a licensed
download and a much larger job. Column names and grain match; the vocabulary
does not.

### Why the scheduler is hand-rolled

dbt and Dagster are what this would use in production. Wrapping either would
demonstrate configuration rather than understanding, so `src/pipeline/dag.py`
implements the parts that matter directly: topological ordering with cycle
detection, content-addressed staleness, incremental materialisation, and
failure isolation. `dbt_reference/` and `dagster_reference/` contain the
equivalent definitions, **authored but never executed**, so the mapping is
explicit. Nothing in this repository runs them.

**Idempotency is measured, not asserted.** Re-running with no source changes:
**11 of 12 nodes served from cache, row counts unchanged.** The twelfth is
`stg_observations`, which is incremental and always runs — new source rows
change its output without changing any code fingerprint, so caching it would be
wrong. A failing node marks its descendants `SKIPPED` and leaves its siblings
alone, so one broken model does not hide the state of the rest.

## Quality suite: 22 tests, scored

Five generic test types in the dbt idiom (`not_null`, `unique`,
`accepted_values`, `relationships`, `freshness`) plus SQL-expression tests. Each
returns the offending rows, because "47 rows failed" is actionable and "FAILED"
is not.

**14 of 22 passed, 8 error-severity failures, 343 failing rows, build blocked.**

Detection scored by intersecting flagged row identifiers with injected ones:

| Defect | Injected | Caught | Row recall |
|---|---:|---:|---:|
| `bad_encounter_class` | 60 | 60 | 100% |
| `conflicting_duplicate_patient` | 15 | 15 | 100% |
| `duplicate_patient` | 25 | 25 | 100% |
| `negative_cost` | 30 | 30 | 100% |
| `null_gender` | 40 | 40 | 100% |
| `orphan_encounter` | 35 | 35 | 100% |
| `out_of_range_observation` | 70 | 70 | 100% |
| `stop_before_start` | 45 | 45 | 100% |
| **`weight_in_pounds`** | **50** | **0** | **0%** |

**8 of 9 classes, 320 of 370 rows (86.5%).**

### The blind spot, kept in the table

`weight_in_pounds` records a weight in pounds while still labelling it kg. 80 kg
becomes 176 — a perfectly plausible body weight. No range check can see it, and
only the heaviest conversions cross the bound. Catching it requires comparing
the *distribution* against an expected one, not checking each row against
limits.

It is in the table because a suite that lists only what it catches is a
marketing document. `tests/test_pipeline.py::test_the_known_blind_spot_is_still_blind`
pins it so it cannot quietly disappear from this README.

## Three bugs the measurement found

Each of these passed review and was caught only because detection was scored
against ground truth.

**1. Testing after a transform measures the transform.** The suite originally
tested `unique(patient_id)` on `staging.patients` and reported a clean pass
while 25 duplicate rows sat in the source. `stg_patients` used `SELECT DISTINCT`,
which repaired them before the test could run. Uniqueness now runs on the
**landing zone**. This is the same reason referential integrity is tested on
staging and not on the marts: the marts inner-join to `person`, so orphans are
already gone and the test would always pass.

**2. `SELECT DISTINCT` fixes the harmless case and misses the dangerous one.**
It collapses identical rows but cannot touch a repeated `patient_id` carrying
*conflicting* attributes. A test found 15 such patients reaching
`marts.patient_summary` as duplicate rows, double-counting every per-patient
aggregate. `stg_patients` now enforces one row per patient with a deterministic
window function — but that is a **decision**, not a repair: one version of the
record is preferred over another on no clinical basis. The landing-zone
`conflicting_duplicate` test reports them so the choice is visible, because the
real fix belongs upstream in whatever produced two versions of a patient.

**3. Scoring at test granularity flatters the suite.** Counting a defect as
"detected" when its mapped test failed at all gave 9/9. `weight_in_pounds`
shares the range test with `out_of_range_observation`, so it scored as caught
while catching none of its own rows. Row-level intersection gives the honest
8/9. A related bug: `accepted_values` returned distinct offending *values*, so
60 bad rows sharing one bad code reported `n_failing = 1`.

The landing zone is also read with `all_varchar=true` on purpose. A loader that
guesses types rejects the malformed row the quality suite exists to find, and
the row disappears before anything can flag it.

## What's real vs synthetic

**Synthetic:** the patient data. `src/pipeline/generate.py` writes Synthea-style
records — 4,000 patients, 18,264 encounters, 36,162 observations — deliberately
messy in the ways real extracts are: inconsistent casing, mixed date formats,
free-text units. Prevalences are set to plausible values; they are not estimates
of anything.

**Real:** everything else. A real DuckDB warehouse, real SQL transformations,
a real DAG runner with real caching and incremental loads, a real quality suite,
and a real Streamlit dashboard. The defect ground truth is real in the sense
that matters: injected row identifiers are recorded independently of the tests,
so recall is measured rather than claimed.

**Not verified:** the dashboard has been smoke-tested (it starts and serves HTTP
200) but not visually reviewed in a browser, so its layout and charts are
unconfirmed.

## Limitations

- **OMOP-shaped, not OMOP-conformant.** No standard concept ID mapping.
- **Vocabulary is tiny.** 8 conditions, 6 medications, 6 measurements.
- **Single-machine DuckDB.** No partitioning, no late-arriving-data handling,
  no backfill orchestration, and the incremental watermark is date-based so a
  source row arriving with an older timestamp would be missed.
- **The quality suite tests structure, not clinical validity.** It will not
  notice that a patient is on a drug with no matching diagnosis.
- **One generator.** Detection recall is specific to the defects injected, and
  the defects were chosen by the same person who wrote the tests — which is the
  standard weakness of this kind of evaluation and the reason the blind spot is
  reported prominently.

## Layout

```
src/pipeline/dag.py         DAG runner: topological order, caching, incremental,
                            failure isolation
src/pipeline/generate.py    synthetic EHR generator + defect injector with
                            ground-truth row ids
src/pipeline/warehouse.py   DuckDB context, landing zone, watermarks
src/pipeline/models.py      staging -> OMOP-shaped marts
src/pipeline/quality.py     test suite and row-level detection scoring
scripts/run_pipeline.py     run everything, write results/
app.py                      Streamlit dashboard
dbt_reference/              dbt models and schema.yml — authored, NOT executed
dagster_reference/          Dagster asset graph — authored, NOT executed
results/                    committed measured outputs
tests/                      21 tests
```

MIT licensed.
