from typing import Dict, List

from pydantic import BaseModel, Field


class PatientProfile(BaseModel):
    patient_id: str
    age: int = Field(..., ge=0, le=120)
    diagnosis: str
    egfr: float = Field(..., ge=0)
    hba1c: float = Field(..., ge=3.0, le=20.0)
    alt_uln_ratio: float = Field(..., ge=0)
    medications: List[str] = Field(default_factory=list)
    trial_id: str = "NCT-05891204"


PROHIBITED_CYP3A4_DRUGS = {
    "ketoconazole",
    "rifampin",
    "ritonavir",
    "itraconazole",
}


def evaluate_hard_safety_rules(patient: PatientProfile) -> Dict:
    hard_exclusions = []
    warnings = []

    if patient.age < 18 or patient.age > 75:
        hard_exclusions.append(
            f"Age {patient.age} outside protocol window [18-75 years]."
        )
    if patient.egfr < 45.0:
        hard_exclusions.append(
            f"Renal Exclusion: eGFR {patient.egfr} mL/min is below "
            "minimum threshold of 45.0."
        )
    if patient.alt_uln_ratio > 2.5:
        hard_exclusions.append(
            f"Hepatic Exclusion: ALT {patient.alt_uln_ratio}x ULN exceeds "
            "2.5x safety limit."
        )
    if patient.hba1c < 7.0 or patient.hba1c > 10.5:
        hard_exclusions.append(
            f"Glycemic Exclusion: HbA1c {patient.hba1c}% outside target "
            "range [7.0% - 10.5%]."
        )

    active_meds_lower = {med.strip().lower() for med in patient.medications}
    ddi_hits = active_meds_lower.intersection(PROHIBITED_CYP3A4_DRUGS)
    if ddi_hits:
        hard_exclusions.append(
            "Contraindicated DDI: Active use of CYP3A4 modulator(s) "
            f"{sorted(ddi_hits)}."
        )

    if 45.0 <= patient.egfr < 60.0:
        warnings.append(
            "Moderate renal impairment (eGFR 45-59): Per protocol Section "
            "5.2, monitor serum creatinine biweekly."
        )

    status = "INELIGIBLE" if hard_exclusions else "POTENTIALLY_ELIGIBLE"
    return {
        "rule_status": status,
        "hard_exclusions": hard_exclusions,
        "clinical_warnings": warnings,
    }
