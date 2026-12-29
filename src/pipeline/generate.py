"""Synthea-style synthetic EHR generator, with injectable defects.

Writes raw CSVs shaped like an EHR export: patients, encounters, conditions,
medications, observations. Deliberately messy in the ways real extracts are —
inconsistent casing, mixed date formats, free-text units — so the transformation
layer has real work to do.

The defect injector is the point of the quality tests. Each defect class is
injected with a known row count, so detection recall is a measurement rather
than a claim. A quality suite that has never caught anything is untested.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

# SNOMED-style condition codes with a plausible prevalence.
CONDITIONS = [
    ("44054006", "Type 2 diabetes mellitus", 0.11),
    ("38341003", "Hypertension", 0.28),
    ("195967001", "Asthma", 0.08),
    ("84114007", "Heart failure", 0.04),
    ("13645005", "COPD", 0.06),
    ("73211009", "Diabetes mellitus", 0.03),
    ("40055000", "Chronic sinusitis", 0.05),
    ("230690007", "Stroke", 0.02),
]

MEDICATIONS = [
    ("860975", "Metformin 500 MG", "44054006"),
    ("314076", "Lisinopril 10 MG", "38341003"),
    ("745679", "Albuterol 0.09 MG/ACTUAT", "195967001"),
    ("197361", "Amlodipine 5 MG", "38341003"),
    ("857005", "Carvedilol 6.25 MG", "84114007"),
    ("309362", "Clopidogrel 75 MG", "230690007"),
]

OBSERVATIONS = [
    ("8302-2", "Body Height", "cm", 165.0, 10.0),
    ("29463-7", "Body Weight", "kg", 80.0, 18.0),
    ("8480-6", "Systolic Blood Pressure", "mm[Hg]", 128.0, 17.0),
    ("8462-4", "Diastolic Blood Pressure", "mm[Hg]", 78.0, 11.0),
    ("2339-0", "Glucose", "mg/dL", 100.0, 26.0),
    ("4548-4", "Hemoglobin A1c", "%", 5.8, 1.1),
]

ENCOUNTER_CLASSES = ["ambulatory", "emergency", "inpatient", "wellness"]
GENDERS = ["M", "F"]
RACES = ["white", "black", "asian", "native", "other"]


@dataclass
class DefectLog:
    """Ground truth for the quality suite: which rows were broken, and how."""

    counts: dict[str, int] = field(default_factory=dict)
    ids: dict[str, list] = field(default_factory=dict)

    def record(self, kind: str, ids) -> None:
        ids = list(ids)
        self.counts[kind] = self.counts.get(kind, 0) + len(ids)
        self.ids.setdefault(kind, []).extend(ids)


def generate(
    n_patients: int = 4000,
    seed: int = 7,
    start_year: int = 2016,
    end_year: int = 2021,
) -> dict[str, pd.DataFrame]:
    rng = np.random.default_rng(seed)

    # --- patients --------------------------------------------------------
    pid = np.array([f"P{i:06d}" for i in range(n_patients)])
    birth = pd.to_datetime("1940-01-01") + pd.to_timedelta(
        rng.integers(0, 70 * 365, n_patients), unit="D"
    )
    patients = pd.DataFrame({
        "patient_id": pid,
        "birthdate": birth.strftime("%Y-%m-%d"),
        "gender": rng.choice(GENDERS, n_patients),
        "race": rng.choice(RACES, n_patients, p=[0.6, 0.15, 0.12, 0.03, 0.10]),
        "state": rng.choice(["NY", "CA", "TX", "MA", "IL"], n_patients),
        # Real extracts are inconsistent about case.
        "marital_status": rng.choice(["M", "S", "m", "s", "D"], n_patients),
    })
    # A realistic ~2% are deceased.
    deceased = rng.random(n_patients) < 0.02
    patients["deathdate"] = np.where(
        deceased,
        (birth + pd.to_timedelta(rng.integers(60 * 365, 95 * 365, n_patients), unit="D"))
        .strftime("%Y-%m-%d"),
        "",
    )

    # --- encounters ------------------------------------------------------
    n_enc = rng.poisson(4.5, n_patients).clip(1, 30)
    enc_patient = np.repeat(pid, n_enc)
    total_enc = len(enc_patient)
    span_days = (pd.Timestamp(f"{end_year}-12-31") - pd.Timestamp(f"{start_year}-01-01")).days
    enc_start = pd.Timestamp(f"{start_year}-01-01") + pd.to_timedelta(
        rng.integers(0, span_days, total_enc), unit="D"
    )
    los = rng.choice([0, 0, 0, 1, 2, 3, 5], total_enc)
    encounters = pd.DataFrame({
        "encounter_id": [f"E{i:08d}" for i in range(total_enc)],
        "patient_id": enc_patient,
        "start": enc_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "stop": (enc_start + pd.to_timedelta(los, unit="D")).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "encounter_class": rng.choice(ENCOUNTER_CLASSES, total_enc,
                                      p=[0.55, 0.18, 0.12, 0.15]),
        "base_cost": np.round(rng.gamma(2.0, 180.0, total_enc), 2),
    })

    # --- conditions ------------------------------------------------------
    rows = []
    for code, desc, prev in CONDITIONS:
        has = rng.random(n_patients) < prev
        for p in pid[has]:
            pe = encounters[encounters.patient_id == p]
            if len(pe) == 0:
                continue
            e = pe.iloc[rng.integers(0, len(pe))]
            rows.append({
                "patient_id": p, "encounter_id": e.encounter_id,
                "code": code, "description": desc, "onset": e.start[:10],
            })
    conditions = pd.DataFrame(rows)

    # --- medications -----------------------------------------------------
    med_rows = []
    for rxcui, desc, reason in MEDICATIONS:
        eligible = conditions[conditions.code == reason].patient_id.unique()
        if len(eligible) == 0:
            continue
        chosen = eligible[rng.random(len(eligible)) < 0.72]
        for p in chosen:
            pe = encounters[encounters.patient_id == p]
            e = pe.iloc[rng.integers(0, len(pe))]
            med_rows.append({
                "patient_id": p, "encounter_id": e.encounter_id,
                "code": rxcui, "description": desc,
                "start": e.start[:10], "reason_code": reason,
            })
    medications = pd.DataFrame(med_rows)

    # --- observations ----------------------------------------------------
    obs_rows = []
    sample = encounters.sample(frac=0.55, random_state=seed)
    for code, desc, unit, mu, sd in OBSERVATIONS:
        take = sample.sample(frac=0.6, random_state=seed + len(code))
        vals = rng.normal(mu, sd, len(take))
        obs_rows.append(pd.DataFrame({
            "patient_id": take.patient_id.to_numpy(),
            "encounter_id": take.encounter_id.to_numpy(),
            "date": [s[:10] for s in take.start],
            "code": code, "description": desc,
            "value": np.round(vals, 1), "units": unit,
        }))
    observations = pd.concat(obs_rows, ignore_index=True)

    return {
        "patients": patients,
        "encounters": encounters,
        "conditions": conditions,
        "medications": medications,
        "observations": observations,
    }


def inject_defects(tables: dict[str, pd.DataFrame], seed: int = 11) -> DefectLog:
    """Break known rows in known ways. Mutates ``tables`` in place."""
    rng = np.random.default_rng(seed)
    log = DefectLog()

    pats, encs, obs = tables["patients"], tables["encounters"], tables["observations"]

    # 1. not_null: missing gender
    i = rng.choice(pats.index, 40, replace=False)
    pats.loc[i, "gender"] = ""
    log.record("null_gender", pats.loc[i, "patient_id"])

    # 2a. unique: exact duplicate patient rows.
    # A staging SELECT DISTINCT silently repairs these, so they are only
    # visible in the landing zone. The quality suite tests for them there.
    dup = pats.sample(25, random_state=seed)

    # 2b. the dangerous case: same patient_id, conflicting attributes.
    # DISTINCT cannot collapse these, so they survive into the marts and
    # double-count every per-patient aggregate.
    conflict = pats.sample(15, random_state=seed + 1).copy()
    conflict["gender"] = conflict["gender"].map({"M": "F", "F": "M"})
    conflict["state"] = "ZZ"

    tables["patients"] = pd.concat([pats, dup, conflict], ignore_index=True)
    log.record("duplicate_patient", dup["patient_id"])
    log.record("conflicting_duplicate_patient", conflict["patient_id"])

    # 3. accepted_values: an out-of-vocabulary encounter class
    i = rng.choice(encs.index, 60, replace=False)
    encs.loc[i, "encounter_class"] = "URGENT_CARE_X"
    log.record("bad_encounter_class", encs.loc[i, "encounter_id"])

    # 4. relationships: encounters pointing at no patient
    i = rng.choice(encs.index, 35, replace=False)
    encs.loc[i, "patient_id"] = "P999999"
    log.record("orphan_encounter", encs.loc[i, "encounter_id"])

    # 5. range: physiologically impossible observations
    i = rng.choice(obs.index, 70, replace=False)
    obs.loc[i, "value"] = obs.loc[i, "value"] * 100
    log.record("out_of_range_observation", obs.loc[i, "encounter_id"].astype(str)
               + "|" + obs.loc[i, "code"].astype(str))

    # 6. negative cost
    i = rng.choice(encs.index, 30, replace=False)
    encs.loc[i, "base_cost"] = -encs.loc[i, "base_cost"].abs()
    log.record("negative_cost", encs.loc[i, "encounter_id"])

    # 7. temporal: stop before start
    i = rng.choice(encs.index, 45, replace=False)
    encs.loc[i, "stop"] = (
        pd.to_datetime(encs.loc[i, "start"]) - pd.Timedelta(days=3)
    ).dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    log.record("stop_before_start", encs.loc[i, "encounter_id"])

    # 8. unit inconsistency: weight recorded in pounds, still labelled kg
    wmask = obs.description == "Body Weight"
    widx = obs[wmask].sample(50, random_state=seed).index
    obs.loc[widx, "value"] = (obs.loc[widx, "value"] * 2.20462).round(1)
    log.record("weight_in_pounds", obs.loc[widx, "encounter_id"].astype(str)
               + "|" + obs.loc[widx, "code"].astype(str))

    return log


def write_raw(tables: dict[str, pd.DataFrame], outdir: str | Path) -> Path:
    outdir = Path(outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    for name, df in tables.items():
        df.to_csv(outdir / f"{name}.csv", index=False)
    return outdir
