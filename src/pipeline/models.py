"""The transformation DAG: landing zone -> staging -> OMOP-style marts.

Layering follows the convention dbt made standard, for the reason it exists:
staging is where messy source columns become typed, clean, renamed ones, and
nothing downstream has to know how the source spelled things.

The mart layer uses OMOP Common Data Model naming (``person``,
``visit_occurrence``, ``condition_occurrence``, ``drug_exposure``,
``measurement``) so the output would be recognisable to anyone who works with
observational health data. It is **OMOP-shaped, not OMOP-conformant** — real
OMOP requires mapping every source code into standard concept IDs via the
Athena vocabulary, which is a licensed download and a much larger job. The
column names and grain match; the vocabulary does not. Saying otherwise would be
the kind of overclaim this repository is built to avoid.
"""

from __future__ import annotations

from .dag import DAG

dag = DAG()


# ---------------------------------------------------------------- staging


@dag.node("stg_patients", description="Typed, deduplicated patients, one row per patient")
def stg_patients(wh) -> int:
    """Enforces one row per ``patient_id``.

    ``SELECT DISTINCT`` alone is not enough and the difference matters. DISTINCT
    collapses *identical* rows, so it quietly repairs an exact duplicate — and
    quietly fails on the dangerous case, a repeated ``patient_id`` carrying
    conflicting attributes. Those survive DISTINCT, reach ``marts.person``, and
    double-count every per-patient aggregate downstream. A test caught exactly
    that here, which is why the window function below exists.

    The ordering makes the survivor deterministic rather than whatever the scan
    happened to return first. It is a **decision**, not a repair: one version of
    the record is being preferred over another on no clinical basis. The
    landing-zone ``conflicting_duplicate`` test reports the conflicts so the
    choice is visible instead of silent, because the real fix belongs upstream
    in whatever produced two versions of the same patient.
    """
    return wh.create_table_as(
        "staging.patients",
        f"""
        SELECT * EXCLUDE (_rn) FROM (
        SELECT
            patient_id,
            TRY_CAST(birthdate AS DATE)                      AS birth_date,
            NULLIF(upper(trim(gender)), '')                  AS gender,
            lower(trim(race))                                AS race,
            upper(trim(state))                               AS state,
            -- source mixes 'M'/'m'; normalise rather than carry both
            NULLIF(upper(trim(marital_status)), '')          AS marital_status,
            TRY_CAST(NULLIF(trim(deathdate), '') AS DATE)    AS death_date,
            row_number() OVER (
                PARTITION BY patient_id
                ORDER BY birthdate, gender, race, state, marital_status, deathdate
            ) AS _rn
        FROM {wh.raw('patients')}
        ) WHERE _rn = 1
        """,
    )


@dag.node("stg_encounters", description="Typed encounters with derived length of stay")
def stg_encounters(wh) -> int:
    return wh.create_table_as(
        "staging.encounters",
        f"""
        SELECT
            encounter_id,
            patient_id,
            TRY_CAST(start AS TIMESTAMP)                     AS start_ts,
            TRY_CAST(stop AS TIMESTAMP)                      AS end_ts,
            lower(trim(encounter_class))                     AS encounter_class,
            TRY_CAST(base_cost AS DOUBLE)                    AS base_cost,
            date_diff('day', TRY_CAST(start AS TIMESTAMP),
                              TRY_CAST(stop AS TIMESTAMP))   AS length_of_stay_days
        FROM {wh.raw('encounters')}
        """,
    )


@dag.node("stg_conditions", description="Typed condition records")
def stg_conditions(wh) -> int:
    return wh.create_table_as(
        "staging.conditions",
        f"""
        SELECT patient_id, encounter_id, trim(code) AS condition_code,
               trim(description) AS condition_name,
               TRY_CAST(onset AS DATE) AS onset_date
        FROM {wh.raw('conditions')}
        """,
    )


@dag.node("stg_medications", description="Typed medication records")
def stg_medications(wh) -> int:
    return wh.create_table_as(
        "staging.medications",
        f"""
        SELECT patient_id, encounter_id, trim(code) AS drug_code,
               trim(description) AS drug_name,
               TRY_CAST(start AS DATE) AS start_date,
               trim(reason_code) AS reason_code
        FROM {wh.raw('medications')}
        """,
    )


@dag.node(
    "stg_observations",
    materialisation="incremental",
    description="Typed observations, loaded incrementally by date",
)
def stg_observations(wh) -> int:
    """Incremental load.

    Only rows newer than the stored watermark are appended, then the watermark
    advances. Re-running without new source data does no work and does not
    duplicate rows, which is the property that makes a nightly schedule safe.
    """
    watermark = wh.get_watermark("stg_observations")
    if not wh.table_exists("staging.observations"):
        wh.execute(
            """
            CREATE TABLE staging.observations (
                patient_id VARCHAR, encounter_id VARCHAR, observed_on DATE,
                measurement_code VARCHAR, measurement_name VARCHAR,
                value_as_number DOUBLE, unit VARCHAR
            )
            """
        )
    wh.execute(
        f"""
        INSERT INTO staging.observations
        SELECT patient_id, encounter_id, TRY_CAST(date AS DATE),
               trim(code), trim(description),
               TRY_CAST(value AS DOUBLE), trim(units)
        FROM {wh.raw('observations')}
        WHERE TRY_CAST(date AS DATE) > DATE '{watermark}'
        """
    )
    newest = wh.sql("SELECT max(observed_on) AS m FROM staging.observations")["m"].iloc[0]
    if newest is not None:
        wh.set_watermark("stg_observations", str(newest))
    return wh.row_count("staging.observations")


# ------------------------------------------------------------------ marts


@dag.node("person", depends_on=["stg_patients"], description="OMOP-style person")
def person(wh) -> int:
    return wh.create_table_as(
        "marts.person",
        """
        SELECT
            patient_id                                   AS person_id,
            birth_date,
            CASE gender WHEN 'M' THEN 8507 WHEN 'F' THEN 8532 ELSE 0 END
                                                         AS gender_concept_id,
            gender, race, state, death_date,
            death_date IS NOT NULL                       AS is_deceased,
            date_diff('year', birth_date,
                      COALESCE(death_date, DATE '2021-12-31')) AS age_years
        FROM staging.patients
        """,
    )


@dag.node(
    "visit_occurrence",
    depends_on=["stg_encounters", "person"],
    description="Encounters restricted to known persons",
)
def visit_occurrence(wh) -> int:
    """Inner join to ``person`` drops orphan encounters.

    That is the correct behaviour for the mart and the reason the quality suite
    runs a referential-integrity test on *staging* rather than here: by this
    point the bad rows are gone and nothing would be reported.
    """
    return wh.create_table_as(
        "marts.visit_occurrence",
        """
        SELECT e.encounter_id AS visit_occurrence_id, e.patient_id AS person_id,
               e.start_ts, e.end_ts, e.encounter_class, e.base_cost,
               e.length_of_stay_days,
               CASE WHEN e.encounter_class = 'inpatient' THEN 9201
                    WHEN e.encounter_class = 'emergency' THEN 9203
                    WHEN e.encounter_class = 'ambulatory' THEN 9202
                    ELSE 0 END AS visit_concept_id
        FROM staging.encounters e
        JOIN marts.person p ON p.person_id = e.patient_id
        """,
    )


@dag.node("condition_occurrence", depends_on=["stg_conditions", "person"])
def condition_occurrence(wh) -> int:
    return wh.create_table_as(
        "marts.condition_occurrence",
        """
        SELECT c.patient_id AS person_id, c.encounter_id AS visit_occurrence_id,
               c.condition_code, c.condition_name, c.onset_date
        FROM staging.conditions c
        JOIN marts.person p ON p.person_id = c.patient_id
        """,
    )


@dag.node("drug_exposure", depends_on=["stg_medications", "person"])
def drug_exposure(wh) -> int:
    return wh.create_table_as(
        "marts.drug_exposure",
        """
        SELECT m.patient_id AS person_id, m.encounter_id AS visit_occurrence_id,
               m.drug_code, m.drug_name, m.start_date, m.reason_code
        FROM staging.medications m
        JOIN marts.person p ON p.person_id = m.patient_id
        """,
    )


@dag.node("measurement", depends_on=["stg_observations", "person"])
def measurement(wh) -> int:
    return wh.create_table_as(
        "marts.measurement",
        """
        SELECT o.patient_id AS person_id, o.encounter_id AS visit_occurrence_id,
               o.observed_on, o.measurement_code, o.measurement_name,
               o.value_as_number, o.unit
        FROM staging.observations o
        JOIN marts.person p ON p.person_id = o.patient_id
        """,
    )


@dag.node(
    "patient_summary",
    depends_on=["person", "visit_occurrence", "condition_occurrence",
                "drug_exposure", "measurement"],
    description="One analytics-ready row per patient",
)
def patient_summary(wh) -> int:
    return wh.create_table_as(
        "marts.patient_summary",
        """
        SELECT
            p.person_id, p.age_years, p.gender, p.race, p.state, p.is_deceased,
            COALESCE(v.n_visits, 0)             AS n_visits,
            COALESCE(v.n_inpatient, 0)          AS n_inpatient_visits,
            COALESCE(v.total_cost, 0)           AS total_cost,
            COALESCE(c.n_conditions, 0)         AS n_conditions,
            COALESCE(d.n_drugs, 0)              AS n_drugs,
            COALESCE(m.n_measurements, 0)       AS n_measurements,
            c.condition_list,
            v.first_visit, v.last_visit
        FROM marts.person p
        LEFT JOIN (
            SELECT person_id, count(*) AS n_visits,
                   sum(CASE WHEN encounter_class = 'inpatient' THEN 1 ELSE 0 END)
                       AS n_inpatient,
                   sum(base_cost) AS total_cost,
                   min(start_ts) AS first_visit, max(start_ts) AS last_visit
            FROM marts.visit_occurrence GROUP BY person_id
        ) v ON v.person_id = p.person_id
        LEFT JOIN (
            SELECT person_id, count(DISTINCT condition_code) AS n_conditions,
                   string_agg(DISTINCT condition_name, '; ') AS condition_list
            FROM marts.condition_occurrence GROUP BY person_id
        ) c ON c.person_id = p.person_id
        LEFT JOIN (
            SELECT person_id, count(DISTINCT drug_code) AS n_drugs
            FROM marts.drug_exposure GROUP BY person_id
        ) d ON d.person_id = p.person_id
        LEFT JOIN (
            SELECT person_id, count(*) AS n_measurements
            FROM marts.measurement GROUP BY person_id
        ) m ON m.person_id = p.person_id
        """,
    )


@dag.node(
    "condition_prevalence",
    depends_on=["patient_summary", "condition_occurrence"],
    description="Prevalence per condition, for the dashboard",
)
def condition_prevalence(wh) -> int:
    return wh.create_table_as(
        "marts.condition_prevalence",
        """
        WITH denom AS (SELECT count(*) AS n FROM marts.person)
        SELECT c.condition_code, c.condition_name,
               count(DISTINCT c.person_id) AS n_patients,
               count(DISTINCT c.person_id) * 1.0 / (SELECT n FROM denom) AS prevalence
        FROM marts.condition_occurrence c
        GROUP BY c.condition_code, c.condition_name
        ORDER BY n_patients DESC
        """,
    )
