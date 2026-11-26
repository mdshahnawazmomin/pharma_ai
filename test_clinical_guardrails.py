from clinical_guardrails import PatientProfile, evaluate_hard_safety_rules


def test_borderline_renal_patient_with_ddi_is_ineligible():
    patient = PatientProfile(
        patient_id="SUBJ-2049",
        age=62,
        diagnosis="Type 2 Diabetes Mellitus",
        egfr=52.0,
        hba1c=8.4,
        alt_uln_ratio=1.2,
        medications=["Metformin", "Ritonavir"],
    )

    result = evaluate_hard_safety_rules(patient)

    assert result["rule_status"] == "INELIGIBLE"
    assert any("Contraindicated DDI" in item for item in result["hard_exclusions"])
    assert any("Moderate renal impairment" in item for item in result["clinical_warnings"])


def test_valid_patient_is_potentially_eligible():
    patient = PatientProfile(
        patient_id="SUBJ-3000",
        age=45,
        diagnosis="Type 2 Diabetes Mellitus",
        egfr=80,
        hba1c=8.2,
        alt_uln_ratio=1.0,
        medications=["Metformin"],
    )

    result = evaluate_hard_safety_rules(patient)

    assert result["rule_status"] == "POTENTIALLY_ELIGIBLE"
    assert result["hard_exclusions"] == []
