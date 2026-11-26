import asyncio
from copy import deepcopy
import json
import logging
import os
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, StreamingResponse
from openai import APIConnectionError, APIError, APIStatusError, AsyncOpenAI

from clinical_guardrails import PatientProfile, evaluate_hard_safety_rules
from protocol_rag import ClinicalProtocolRAG


logger = logging.getLogger(__name__)
rag = ClinicalProtocolRAG()

PROTOCOL_KB = [
    {
        "trial_id": "NCT-05891204",
        "section": "Section 4.1 Inclusion Criteria",
        "text": "Adults aged 18-75 with confirmed Type 2 Diabetes Mellitus, HbA1c between 7.0% and 10.5%, and stable metformin therapy for >= 8 weeks.",
    },
    {
        "trial_id": "NCT-05891204",
        "section": "Section 4.2 Exclusion Criteria",
        "text": "Exclude patients with eGFR < 45 mL/min/1.73m2, ALT or AST > 2.5x ULN, history of pancreatitis, or concurrent strong CYP3A4 inhibitors (ketoconazole, ritonavir) or inducers (rifampin).",
    },
    {
        "trial_id": "NCT-05891204",
        "section": "Section 5.2 Renal Monitoring",
        "text": "Patients with moderate renal impairment (eGFR 45-59 mL/min) are eligible but require biweekly serum creatinine and eGFR safety labs during the 24-week titration phase.",
    },
    {
        "trial_id": "NCT-05891204",
        "section": "Section 6.4 Washout Rules",
        "text": "Prior GLP-1 receptor agonist therapy requires a mandatory 28-day washout period prior to Baseline Visit 1.",
    },
]

DEMO_PATIENT_SEEDS = [
    {
        "patient_id": "DEMO-1001",
        "age": 45,
        "condition": "Type 2 Diabetes",
        "days_ago": 0,
        "care_unit": "Endocrinology",
        "status": "Monitoring",
        "admission_reason": "Synthetic observation for glucose management",
        "care_team": "Endocrinology team A",
        "vitals": {"Blood pressure": "128/78 mmHg", "Heart rate": "78 bpm", "Temperature": "36.7 C", "SpO2": "98%"},
        "labs": [{"test": "HbA1c", "result": "8.4%"}, {"test": "Creatinine", "result": "0.9 mg/dL"}],
        "medications": ["Metformin"],
        "allergies": ["None listed in this synthetic record"],
        "next_action": "Demo event: routine chart review",
        "disposition": "Sample status: discharge planning",
    },
    {
        "patient_id": "DEMO-1002",
        "age": 67,
        "condition": "Hypertension",
        "days_ago": 1,
        "care_unit": "Cardiology",
        "status": "Stable",
        "admission_reason": "Synthetic observation for blood-pressure monitoring",
        "care_team": "Cardiology team A",
        "vitals": {"Blood pressure": "142/86 mmHg", "Heart rate": "72 bpm", "Temperature": "36.6 C", "SpO2": "97%"},
        "labs": [{"test": "Potassium", "result": "4.1 mmol/L"}, {"test": "Creatinine", "result": "1.0 mg/dL"}],
        "medications": ["Amlodipine", "Losartan"],
        "allergies": ["None listed in this synthetic record"],
        "next_action": "Demo event: scheduled observations review",
        "disposition": "Sample status: ongoing observation",
    },
    {
        "patient_id": "DEMO-1003",
        "age": 58,
        "condition": "Heart Failure",
        "days_ago": 2,
        "care_unit": "Cardiology",
        "status": "In review",
        "admission_reason": "Synthetic admission for shortness-of-breath evaluation",
        "care_team": "Cardiology team B",
        "vitals": {"Blood pressure": "118/74 mmHg", "Heart rate": "88 bpm", "Temperature": "36.8 C", "SpO2": "95%"},
        "labs": [{"test": "BNP", "result": "Demo result: elevated"}, {"test": "Creatinine", "result": "1.2 mg/dL"}],
        "medications": ["Furosemide", "Carvedilol"],
        "allergies": ["Sulfa drugs (synthetic example)"],
        "next_action": "Demo event: multidisciplinary review",
        "disposition": "Sample status: care-plan review",
    },
    {
        "patient_id": "DEMO-1004",
        "age": 34,
        "condition": "Asthma",
        "days_ago": 7,
        "care_unit": "Pulmonology",
        "status": "Stable",
        "admission_reason": "Synthetic observation following a respiratory flare",
        "care_team": "Pulmonology team A",
        "vitals": {"Blood pressure": "116/72 mmHg", "Heart rate": "76 bpm", "Temperature": "36.5 C", "SpO2": "97%"},
        "labs": [{"test": "Peak flow", "result": "Demo result: improving"}, {"test": "CBC", "result": "Demo result: reviewed"}],
        "medications": ["Albuterol", "Budesonide"],
        "allergies": ["None listed in this synthetic record"],
        "next_action": "Demo event: respiratory assessment review",
        "disposition": "Sample status: discharge planning",
    },
    {
        "patient_id": "DEMO-1005",
        "age": 72,
        "condition": "Chronic Kidney Disease",
        "days_ago": 10,
        "care_unit": "Nephrology",
        "status": "Monitoring",
        "admission_reason": "Synthetic observation for renal-function monitoring",
        "care_team": "Nephrology team A",
        "vitals": {"Blood pressure": "134/80 mmHg", "Heart rate": "74 bpm", "Temperature": "36.6 C", "SpO2": "98%"},
        "labs": [{"test": "eGFR", "result": "Demo result: 48 mL/min"}, {"test": "Potassium", "result": "4.4 mmol/L"}],
        "medications": ["Lisinopril"],
        "allergies": ["None listed in this synthetic record"],
        "next_action": "Demo event: renal panel review",
        "disposition": "Sample status: ongoing monitoring",
    },
    {
        "patient_id": "DEMO-1006",
        "age": 51,
        "condition": "Pneumonia",
        "days_ago": 14,
        "care_unit": "Internal Medicine",
        "status": "In review",
        "admission_reason": "Synthetic admission for respiratory infection observation",
        "care_team": "Internal Medicine team A",
        "vitals": {"Blood pressure": "122/76 mmHg", "Heart rate": "84 bpm", "Temperature": "37.2 C", "SpO2": "96%"},
        "labs": [{"test": "CBC", "result": "Demo result: reviewed"}, {"test": "CRP", "result": "Demo result: trending"}],
        "medications": ["Amoxicillin (synthetic example)"],
        "allergies": ["Penicillin (synthetic example)"],
        "next_action": "Demo event: scheduled progress review",
        "disposition": "Sample status: care-plan review",
    },
    {
        "patient_id": "DEMO-1007",
        "age": 29,
        "condition": "Type 2 Diabetes",
        "days_ago": 30,
        "care_unit": "Endocrinology",
        "status": "Stable",
        "admission_reason": "Synthetic admission for metabolic assessment",
        "care_team": "Endocrinology team B",
        "vitals": {"Blood pressure": "120/74 mmHg", "Heart rate": "70 bpm", "Temperature": "36.6 C", "SpO2": "99%"},
        "labs": [{"test": "HbA1c", "result": "7.8%"}, {"test": "Glucose", "result": "Demo result: reviewed"}],
        "medications": ["Metformin"],
        "allergies": ["None listed in this synthetic record"],
        "next_action": "Demo event: routine chart review",
        "disposition": "Sample status: follow-up planning",
    },
    {
        "patient_id": "DEMO-1008",
        "age": 83,
        "condition": "Hypertension",
        "days_ago": 45,
        "care_unit": "Cardiology",
        "status": "Monitoring",
        "admission_reason": "Synthetic observation for cardiovascular monitoring",
        "care_team": "Cardiology team C",
        "vitals": {"Blood pressure": "138/82 mmHg", "Heart rate": "76 bpm", "Temperature": "36.7 C", "SpO2": "97%"},
        "labs": [{"test": "Sodium", "result": "139 mmol/L"}, {"test": "Creatinine", "result": "1.1 mg/dL"}],
        "medications": ["Amlodipine"],
        "allergies": ["None listed in this synthetic record"],
        "next_action": "Demo event: scheduled observations review",
        "disposition": "Sample status: ongoing observation",
    },
    {
        "patient_id": "DEMO-1009",
        "age": 63,
        "condition": "COPD",
        "days_ago": 90,
        "care_unit": "Pulmonology",
        "status": "Stable",
        "admission_reason": "Synthetic admission for breathing assessment",
        "care_team": "Pulmonology team B",
        "vitals": {"Blood pressure": "126/78 mmHg", "Heart rate": "80 bpm", "Temperature": "36.7 C", "SpO2": "95%"},
        "labs": [{"test": "SpO2", "result": "95%"}, {"test": "CBC", "result": "Demo result: reviewed"}],
        "medications": ["Tiotropium"],
        "allergies": ["None listed in this synthetic record"],
        "next_action": "Demo event: respiratory assessment review",
        "disposition": "Sample status: follow-up planning",
    },
    {
        "patient_id": "DEMO-1010",
        "age": 40,
        "condition": "Chronic Kidney Disease",
        "days_ago": 120,
        "care_unit": "Nephrology",
        "status": "In review",
        "admission_reason": "Synthetic observation for renal lab review",
        "care_team": "Nephrology team B",
        "vitals": {"Blood pressure": "124/76 mmHg", "Heart rate": "72 bpm", "Temperature": "36.5 C", "SpO2": "98%"},
        "labs": [{"test": "eGFR", "result": "Demo result: 62 mL/min"}, {"test": "Potassium", "result": "4.0 mmol/L"}],
        "medications": ["Losartan"],
        "allergies": ["None listed in this synthetic record"],
        "next_action": "Demo event: renal panel review",
        "disposition": "Sample status: care-plan review",
    },
]

PATIENT_FEED_EVENTS = [
    {"status": "Monitoring", "last_event": "Vitals recorded"},
    {"status": "In review", "last_event": "Lab panel updated"},
    {"status": "Stable", "last_event": "Care plan reviewed"},
]


def create_demo_patients():
    today = date.today()
    updated_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    patients = []
    for seed in DEMO_PATIENT_SEEDS:
        patient = deepcopy(seed)
        days_ago = patient.pop("days_ago")
        patient["admission_date"] = (today - timedelta(days=days_ago)).isoformat()
        patient["last_event"] = "Admission record created"
        patient["updated_at"] = updated_at
        patients.append(patient)
    return patients


@asynccontextmanager
async def lifespan(app: FastAPI):
    rag.ingest_protocols(PROTOCOL_KB)
    yield


app = FastAPI(
    title="Clinical Trial & Pharmacovigilance Copilot",
    lifespan=lifespan,
)

SCREENING_PAGE = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="theme-color" content="#111c2c">
  <title>Pharma Copilot | Clinical Eligibility</title>
  <style>
    :root {
      color-scheme: dark;
      font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      color: #e5edf8;
      background: #111c2c;
      font-synthesis: none;
      text-rendering: optimizeLegibility;
      --panel: #1c2b3e;
      --panel-raised: #263b52;
      --border: #3a5068;
      --muted: #9aacc0;
      --blue: #66a8ed;
      --green: #53d593;
      --red: #ff6d73;
      --amber: #ffbd4a;
    }
    * { box-sizing: border-box; }
    body { margin: 0; min-width: 320px; min-height: 100vh; background: radial-gradient(ellipse at 75% 100%, #1a2a3d 0, #111c2c 62%); }
    button, input, textarea { font: inherit; }
    button { color: inherit; }
    .app-header { height: 40px; display: flex; align-items: center; justify-content: space-between; padding: 0 18px; background: #202f42; border-bottom: 1px solid #34485e; }
    .brand { display: flex; align-items: center; gap: 8px; color: #dce8f6; font-size: 14px; letter-spacing: .01em; }
    .brand svg { color: #76aef0; }
    .brand strong { font-weight: 750; }
    .brand-separator { color: #8193a8; }
    .connection { display: inline-flex; align-items: center; gap: 7px; padding: 4px 9px; border: 1px solid #315c4d; border-radius: 999px; background: #183c36; color: #80e5b0; font-size: 10px; font-weight: 700; letter-spacing: .04em; }
    .connection-dot { width: 7px; height: 7px; border-radius: 50%; background: var(--green); box-shadow: 0 0 8px #53d593a8; }
    .workspace { min-height: calc(100vh - 40px); display: grid; grid-template-columns: 73px minmax(0, 1fr); }
    .sidebar { display: flex; flex-direction: column; align-items: stretch; gap: 5px; padding: 10px 5px; border-right: 1px solid #34485e; background: #1b2a3d; }
    .nav-item { display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 4px; min-height: 55px; padding: 7px 2px; border: 1px solid transparent; border-radius: 7px; background: transparent; color: #aab9ca; text-decoration: none; font-size: 10px; cursor: pointer; }
    .nav-item svg { width: 18px; height: 18px; }
    .nav-item:hover, .nav-item:focus-visible { background: #27394e; color: #f0f6ff; outline: none; }
    .nav-item.active { border-color: #38536c; background: #2b4057; color: #f2f7ff; box-shadow: inset 3px 0 #72aef0; }
    main { width: min(1540px, 100%); min-width: 0; margin: 0 auto; padding: 10px 13px 12px; }
    .patient-bar { display: grid; grid-template-columns: minmax(0, 1fr) auto; align-items: stretch; gap: 12px; margin-bottom: 12px; }
    .patient-summary, .panel { border: 1px solid var(--border); border-radius: 9px; background: linear-gradient(145deg, #223247, #1a293b); box-shadow: 0 8px 24px #07111f35; }
    .patient-summary { display: flex; min-width: 0; align-items: center; justify-content: space-between; gap: 12px; padding: 10px 13px; }
    .patient-data { display: grid; min-width: 0; grid-template-columns: repeat(3, minmax(0, auto)); gap: 8px 18px; }
    .data-item { display: flex; min-width: 0; align-items: baseline; gap: 5px; color: #b6c4d4; font-size: 12px; white-space: nowrap; }
    .data-item svg { width: 14px; height: 14px; flex: 0 0 auto; align-self: center; color: #9aacc0; }
    .data-label { color: #9aacc0; }
    .data-value { overflow: hidden; color: #f0f4fa; font-weight: 600; text-overflow: ellipsis; }
    .summary-divider { width: 1px; min-height: 38px; background: #40546a; }
    .edit-profile { display: inline-flex; align-items: center; gap: 6px; flex: 0 0 auto; padding: 7px 9px; border: 1px solid #425a73; border-radius: 6px; background: #2a3e54; color: #d7e5f4; font-size: 11px; cursor: pointer; }
    .edit-profile:hover { border-color: #77a9df; background: #344d67; }
    .verdict { display: flex; min-width: 190px; flex-direction: column; justify-content: center; align-items: center; gap: 2px; padding: 6px 13px; border: 1px solid #526276; border-radius: 9px; background: #27384a; text-align: center; }
    .verdict strong { font-size: 21px; line-height: 1.15; letter-spacing: .02em; }
    .verdict span { color: #bfccda; font-size: 10px; }
    .verdict.ineligible { border-color: #ad4d56; background: linear-gradient(135deg, #742b32, #57252e); color: #fff1f1; }
    .verdict.eligible { border-color: #3c8b69; background: linear-gradient(135deg, #205d4b, #214b44); color: #e5fff2; }
    .verdict.pending { border-color: #526276; background: #27384a; }
    .dashboard { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr); gap: 12px; align-items: stretch; }
    .panel { min-width: 0; padding: 11px; }
    .guardrails-panel { min-height: min(440px, calc(100vh - 140px)); }
    .right-column { display: grid; min-width: 0; grid-template-rows: minmax(0, auto) minmax(190px, 1fr); gap: 12px; }
    .panel-heading { display: flex; align-items: center; justify-content: space-between; gap: 8px; margin: 0 0 9px; color: #dce7f3; font-size: 12px; font-weight: 750; letter-spacing: .025em; }
    .heading-label { display: inline-flex; align-items: center; gap: 7px; }
    .heading-label svg { width: 15px; height: 15px; color: #a9bfd5; }
    .run-button { display: inline-flex; align-items: center; justify-content: center; gap: 7px; width: auto; min-height: 30px; padding: 6px 10px; border: 1px solid #5b97d4; border-radius: 6px; background: linear-gradient(135deg, #367ac0, #2864a4); color: white; font-size: 11px; font-weight: 700; cursor: pointer; box-shadow: 0 4px 12px #0a16264a; }
    .run-button:hover { background: linear-gradient(135deg, #438bd2, #3475b9); }
    .run-button:disabled { opacity: .65; cursor: wait; }
    .status-line { display: flex; align-items: center; gap: 7px; margin: 0 0 10px; color: var(--muted); font-size: 11px; }
    .status-line::before { width: 7px; height: 7px; border-radius: 50%; background: #8496aa; content: ""; }
    .status-line[data-state="streaming"]::before { background: var(--green); box-shadow: 0 0 8px #53d593aa; animation: pulse 1.4s infinite; }
    .status-line[data-state="error"]::before { background: var(--red); }
    @keyframes pulse { 50% { opacity: .45; } }
    .guardrail-group { margin: 0 0 8px; overflow: hidden; border: 1px solid; border-radius: 7px; }
    .group-title { display: flex; align-items: center; gap: 8px; padding: 7px 10px; font-size: 11px; font-weight: 750; }
    .group-icon { display: inline-grid; width: 15px; height: 15px; place-items: center; border-radius: 50%; color: #1a2431; font-size: 11px; font-weight: 900; }
    .exclusions { border-color: #9e424c; background: #2a2732; }
    .exclusions .group-title { border-bottom: 1px solid #9e424c; background: linear-gradient(90deg, #702b33, #51252d); color: #fff0ef; }
    .exclusions .group-icon { background: #ff6d73; }
    .warnings { border-color: #a77a31; background: #2e2c2a; }
    .warnings .group-title { border-bottom: 1px solid #a77a31; background: linear-gradient(90deg, #6d5123, #514024); color: #fff3d4; }
    .warnings .group-icon { background: var(--amber); }
    .rule-list { display: grid; gap: 0; margin: 0; padding: 0; list-style: none; }
    .rule-item { display: grid; grid-template-columns: 15px minmax(0, 1fr); gap: 7px; align-items: start; padding: 8px 10px; color: #e6edf5; font-size: 11px; line-height: 1.45; }
    .rule-item + .rule-item { border-top: 1px solid #ffffff12; }
    .rule-chevron { color: #9aadc1; font-size: 15px; line-height: 1.1; }
    .empty-state { padding: 12px 11px; border: 1px dashed #455b72; border-radius: 7px; color: #aebccd; font-size: 11px; line-height: 1.5; }
    .citation-list { display: grid; gap: 6px; margin: 0; padding: 0; list-style: none; }
    .citation-card { padding: 8px 10px; border: 1px solid #45627d; border-radius: 7px; background: linear-gradient(110deg, #2d4863, #263d55); color: #dae6f2; font-size: 11px; line-height: 1.4; overflow-wrap: anywhere; }
    .citation-card strong { display: block; margin-bottom: 2px; color: #f1f6fc; font-size: 11px; }
    .rationale-panel { display: flex; min-height: 0; flex-direction: column; }
    .live-badge { display: inline-flex; align-items: center; gap: 5px; padding: 3px 7px; border: 1px solid #705f3e; border-radius: 999px; background: #403925; color: #ffcf72; font-size: 9px; font-weight: 750; white-space: nowrap; }
    .live-badge::before { width: 6px; height: 6px; border-radius: 50%; background: var(--amber); content: ""; }
    .live-badge.streaming::before { background: var(--green); box-shadow: 0 0 7px #53d593a8; }
    #rationale { min-height: 96px; margin: 0; color: #edf2f8; font-size: 12px; line-height: 1.55; white-space: pre-wrap; overflow-wrap: anywhere; }
    .cursor { display: inline-block; width: 7px; height: 15px; margin-left: 3px; vertical-align: -3px; background: #dce8f5; animation: blink 1s steps(2, start) infinite; }
    @keyframes blink { to { visibility: hidden; } }
    details.activity { margin-top: auto; padding-top: 9px; border-top: 1px solid #ffffff18; }
    details.activity summary { color: #aebccd; font-size: 10px; cursor: pointer; }
    .activity-content { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-top: 7px; }
    .clear-log { padding: 4px 7px; border: 1px solid #465b70; border-radius: 5px; background: #2a3a4d; color: #ccd9e6; font-size: 10px; cursor: pointer; }
    #activity-log { max-height: 100px; min-height: 28px; flex: 1; margin: 0; overflow: auto; color: #aebccd; font-size: 10px; line-height: 1.5; white-space: pre-wrap; overflow-wrap: anywhere; }
    .disclaimer { margin: 9px 0 0; color: #8598ac; font-size: 9px; line-height: 1.4; }
    [hidden] { display: none !important; }
    #dashboard { width: 100%; min-width: 0; }
    .patients-view { display: flex; min-height: calc(100vh - 60px); flex-direction: column; gap: 12px; }
    .patients-heading { display: flex; justify-content: space-between; align-items: flex-start; gap: 16px; }
    .patients-heading h1 { margin: 2px 0 4px; color: #edf4fb; font-size: clamp(20px, 2vw, 27px); letter-spacing: -.025em; }
    .patients-heading p { margin: 0; color: var(--muted); font-size: 11px; line-height: 1.5; }
    .eyebrow { color: #84b9ee !important; font-size: 9px !important; font-weight: 800; letter-spacing: .12em; }
    .feed-status { display: flex; flex: 0 0 auto; align-items: center; gap: 8px; padding: 7px 10px; border: 1px solid #465b70; border-radius: 7px; background: #1b2b3d; color: #c3d0de; font-size: 10px; }
    .feed-status::before { width: 7px; height: 7px; border-radius: 50%; background: #8c9aaa; content: ""; }
    .feed-status[data-state="connected"] { border-color: #315c4d; color: #9ce8bd; }
    .feed-status[data-state="connected"]::before { background: var(--green); box-shadow: 0 0 8px #53d593a8; }
    .feed-status[data-state="error"] { border-color: #9e424c; color: #ffc1c3; }
    .feed-controls { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; justify-content: flex-end; }
    .feed-button { min-height: 30px; padding: 6px 10px; border: 1px solid #465b70; border-radius: 6px; background: #2a3a4d; color: #d3deea; font-size: 10px; font-weight: 700; cursor: pointer; }
    .feed-button:hover:not(:disabled) { border-color: #77a9df; background: #344d67; }
    .feed-button.start { border-color: #3c8b69; background: #205d4b; color: #e5fff2; }
    .feed-button.stop { border-color: #9e424c; background: #57252e; color: #ffe8e8; }
    .feed-button:disabled { cursor: default; opacity: .5; }
    .patients-toolbar { display: flex; justify-content: space-between; align-items: center; gap: 12px; }
    .patients-toolbar h2 { margin: 0; color: #e3edf7; font-size: 13px; }
    .patients-toolbar p { margin: 4px 0 0; color: var(--muted); font-size: 10px; }
    .clear-filters { padding: 6px 9px; border: 1px solid #465b70; border-radius: 6px; background: #2a3a4d; color: #d3deea; font-size: 10px; cursor: pointer; }
    .clear-filters:hover { border-color: #77a9df; }
    .patient-metrics { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 10px; }
    .metric-card { padding: 11px 13px; border: 1px solid var(--border); border-radius: 8px; background: linear-gradient(135deg, #223247, #1a293b); }
    .metric-label { display: block; color: #aebccd; font-size: 10px; }
    .metric-value { display: block; margin-top: 5px; color: #f0f5fb; font-size: 22px; font-weight: 750; line-height: 1.1; }
    .metric-note { display: block; margin-top: 4px; color: #8296ab; font-size: 9px; }
    .filter-grid { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); align-items: end; gap: 9px; margin-top: 12px; }
    .filter-control { display: block; min-width: 0; color: #aebccd; font-size: 10px; font-weight: 650; }
    .filter-control input, .filter-control select { display: block; width: 100%; height: 34px; margin-top: 5px; padding: 6px 8px; border: 1px solid #465d74; border-radius: 6px; outline: none; background: #142235; color: #eef4fa; font-size: 11px; }
    .filter-control input:focus, .filter-control select:focus { border-color: #6ca9e8; box-shadow: 0 0 0 2px #6ca9e82b; }
    .patients-count { margin: 10px 0 0; color: #9aacc0; font-size: 10px; }
    .table-panel { min-height: 0; flex: 1; padding: 0; overflow: hidden; }
    .table-scroll { width: 100%; overflow: auto; }
    .patient-table { width: 100%; border-collapse: collapse; text-align: left; }
    .patient-table th { position: sticky; top: 0; z-index: 1; padding: 10px 12px; border-bottom: 1px solid #41566d; background: #223247; color: #aebccd; font-size: 9px; font-weight: 750; letter-spacing: .055em; text-transform: uppercase; white-space: nowrap; }
    .patient-table td { padding: 10px 12px; border-bottom: 1px solid #ffffff12; color: #dce6f0; font-size: 11px; white-space: nowrap; }
    .patient-table tbody tr:hover { background: #ffffff08; }
    .patient-table tbody tr.patient-row { cursor: pointer; }
    .patient-id { color: #88baf0 !important; font-weight: 750; }
    .patient-status { display: inline-flex; align-items: center; gap: 6px; padding: 4px 7px; border: 1px solid #4d6277; border-radius: 999px; background: #2b3c4f; color: #d6e0ea; font-size: 9px; }
    .patient-status::before { width: 6px; height: 6px; border-radius: 50%; background: #aab8c7; content: ""; }
    .patient-status.monitoring::before { background: var(--amber); }
    .patient-status.stable::before { background: var(--green); }
    .patient-status.review::before { background: #78b9ff; }
    .patient-event { display: block; color: #9aacc0; font-size: 9px; }
    .patient-time { display: block; margin-top: 3px; color: #788ca1; font-size: 9px; }
    .patient-link { padding: 0; border: 0; background: transparent; color: #88baf0; font-size: 11px; font-weight: 750; cursor: pointer; }
    .patient-link:hover { color: #c1e0ff; text-decoration: underline; }
    .no-patients { padding: 25px !important; color: #aebccd !important; text-align: center; white-space: normal !important; }
    .patient-detail-dialog { width: min(820px, calc(100% - 28px)); }
    .detail-header { display: flex; justify-content: space-between; align-items: flex-start; gap: 12px; padding: 15px 18px; border-bottom: 1px solid #3a5068; }
    .detail-header h2 { margin: 3px 0 0; font-size: 18px; }
    .detail-body { padding: 14px 18px 18px; }
    .detail-overview { display: flex; flex-wrap: wrap; gap: 7px; margin-bottom: 12px; }
    .detail-chip { padding: 5px 8px; border: 1px solid #465b70; border-radius: 999px; background: #24374b; color: #d7e3ef; font-size: 10px; }
    .detail-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px; }
    .detail-card { min-width: 0; padding: 11px; border: 1px solid #3b5066; border-radius: 8px; background: #1a293b; }
    .detail-card h3 { margin: 0 0 9px; color: #dce7f3; font-size: 11px; }
    .detail-card dl { display: grid; grid-template-columns: minmax(90px, .7fr) minmax(0, 1.3fr); gap: 7px 10px; margin: 0; font-size: 10px; }
    .detail-card dt { color: #8fa3b8; }
    .detail-card dd { margin: 0; color: #e0e9f2; overflow-wrap: anywhere; }
    .detail-list { display: grid; gap: 6px; margin: 0; padding: 0; list-style: none; }
    .detail-list li { display: flex; justify-content: space-between; gap: 12px; padding-bottom: 5px; border-bottom: 1px solid #ffffff12; color: #9aacc0; font-size: 10px; }
    .detail-list strong { color: #e0e9f2; font-weight: 600; text-align: right; }
    .detail-disclaimer { margin: 12px 0 0; color: #8799ad; font-size: 9px; line-height: 1.5; }
    .patient-table.compact th, .patient-table.compact td { padding-top: 6px; padding-bottom: 6px; }
    .settings-view { display: flex; min-height: calc(100vh - 60px); flex-direction: column; gap: 12px; }
    .settings-view h1 { margin: 2px 0 4px; color: #edf4fb; font-size: 24px; }
    .settings-view > header p { margin: 0; color: var(--muted); font-size: 11px; }
    .settings-panel { max-width: 760px; padding: 0 14px; }
    .settings-panel h2 { margin: 14px 0 4px; color: #e3edf7; font-size: 13px; }
    .settings-intro { margin: 0 0 10px; color: #91a4b9; font-size: 10px; line-height: 1.5; }
    .setting-row { display: flex; align-items: center; justify-content: space-between; gap: 16px; padding: 13px 0; border-top: 1px solid #ffffff14; cursor: pointer; }
    .setting-copy { display: grid; gap: 3px; }
    .setting-copy strong { color: #e1eaf3; font-size: 11px; }
    .setting-copy span { color: #91a4b9; font-size: 10px; line-height: 1.4; }
    .setting-row input[type="checkbox"] { width: 17px; height: 17px; flex: 0 0 auto; accent-color: #4a93dc; }
    .settings-source { max-width: 760px; padding: 12px 14px; border: 1px solid #45627d; border-radius: 8px; background: #20354a; color: #c4d2e0; font-size: 10px; line-height: 1.5; }
    .settings-source strong { color: #edf4fb; }
    dialog { width: min(460px, calc(100% - 28px)); max-height: min(90vh, 720px); padding: 0; overflow: auto; border: 1px solid #49617a; border-radius: 12px; background: #1c2b3e; color: #e5edf8; box-shadow: 0 24px 80px #0009; }
    dialog::backdrop { background: #07111dcc; backdrop-filter: blur(3px); }
    .dialog-header { display: flex; align-items: center; justify-content: space-between; padding: 15px 18px; border-bottom: 1px solid #3a5068; }
    .dialog-header h2 { margin: 0; font-size: 15px; }
    .close-dialog { padding: 3px 8px; border: 0; background: transparent; color: #aebccd; font-size: 22px; cursor: pointer; }
    #screen-form { padding: 12px 18px 18px; }
    .form-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 0 12px; }
    .form-field { min-width: 0; }
    .form-field.wide { grid-column: 1 / -1; }
    #screen-form label { display: block; margin: 10px 0 5px; color: #c8d5e3; font-size: 11px; font-weight: 650; }
    #screen-form input, #screen-form textarea { width: 100%; padding: 9px 10px; border: 1px solid #465d74; border-radius: 6px; outline: none; background: #142235; color: #eef4fa; font-size: 12px; }
    #screen-form input:focus, #screen-form textarea:focus { border-color: #6ca9e8; box-shadow: 0 0 0 2px #6ca9e82b; }
    #screen-form textarea { min-height: 60px; resize: vertical; }
    .dialog-actions { display: flex; justify-content: flex-end; gap: 8px; margin-top: 16px; }
    .dialog-actions button { padding: 8px 11px; border: 1px solid #465b70; border-radius: 6px; background: #2a3a4d; font-size: 11px; cursor: pointer; }
    .dialog-actions .run-button { border-color: #5b97d4; background: linear-gradient(135deg, #367ac0, #2864a4); }
    @media (min-width: 1100px) and (min-height: 620px) {
      .workspace { height: calc(100vh - 40px); min-height: 520px; }
      main { display: flex; flex-direction: column; }
      .dashboard { min-height: 0; flex: 1; }
      .guardrails-panel { min-height: 0; }
    }
    @media (max-width: 760px) {
      .workspace { grid-template-columns: 57px minmax(0, 1fr); }
      .sidebar { padding-right: 3px; padding-left: 3px; }
      main { padding: 9px; }
      .patient-bar { grid-template-columns: 1fr; gap: 8px; }
      .patient-summary { align-items: flex-start; }
      .patient-data { grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 7px 10px; }
      .data-item { font-size: 10px; }
      .summary-divider { display: none; }
      .verdict { min-height: 55px; }
      .verdict strong { font-size: 18px; }
      .dashboard { grid-template-columns: 1fr; }
      .guardrails-panel { min-height: 180px; }
      .right-column { grid-template-rows: auto auto; }
      .rationale-panel { min-height: 210px; }
      .patients-view { min-height: calc(100vh - 70px); }
      .settings-view { min-height: calc(100vh - 70px); }
      .patient-metrics { grid-template-columns: repeat(2, minmax(0, 1fr)); }
      .filter-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
      .filter-reset { grid-column: 1 / -1; justify-self: end; }
    }
    @media (max-width: 440px) {
      .app-header { padding: 0 10px; }
      .brand { font-size: 12px; }
      .brand .brand-context, .connection-label { display: none; }
      .patient-summary { padding: 9px; }
      .patient-data { grid-template-columns: 1fr 1fr; }
      .data-item { white-space: normal; }
      .data-value { overflow-wrap: anywhere; }
      .edit-profile { padding: 6px; font-size: 0; }
      .edit-profile svg { width: 16px; height: 16px; }
      .form-grid { grid-template-columns: 1fr; }
      .form-field.wide { grid-column: auto; }
      .patients-heading { flex-direction: column; }
      .filter-grid { grid-template-columns: 1fr 1fr; gap: 8px; }
      .filter-control:nth-child(3) { grid-column: 1 / -1; }
      .patient-table { min-width: 740px; }
      .detail-grid { grid-template-columns: 1fr; }
    }
    @media (prefers-reduced-motion: reduce) {
      *, *::before, *::after { animation-duration: .01ms !important; animation-iteration-count: 1 !important; scroll-behavior: auto !important; }
    }
  </style>
</head>
<body>
  <header class="app-header">
    <div class="brand">
      <svg viewBox="0 0 24 24" width="21" height="21" fill="none" aria-hidden="true"><path d="M3 8.5 12 3l9 5.5v7L12 21l-9-5.5v-7Z" stroke="currentColor" stroke-width="1.7"/><path d="M8 12h8M12 8v8" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/></svg>
      <strong>PHARMA COPILOT</strong><span class="brand-separator">/</span><span class="brand-context">Real-Time Clinical Eligibility</span>
    </div>
    <div class="connection"><span class="connection-dot"></span><span class="connection-label">READY TO SCREEN</span></div>
  </header>
  <div class="workspace">
    <nav class="sidebar" aria-label="Main navigation">
      <a class="nav-item active" id="dashboard-nav" href="#dashboard" aria-current="page">
        <svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><rect x="3" y="3" width="7" height="7" rx="1" stroke="currentColor" stroke-width="1.7"/><rect x="14" y="3" width="7" height="7" rx="1" stroke="currentColor" stroke-width="1.7"/><rect x="3" y="14" width="7" height="7" rx="1" stroke="currentColor" stroke-width="1.7"/><rect x="14" y="14" width="7" height="7" rx="1" stroke="currentColor" stroke-width="1.7"/></svg>
        <span>Dashboard</span>
      </a>
      <button class="nav-item" id="patients-nav" type="button">
        <svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><circle cx="9" cy="8" r="3" stroke="currentColor" stroke-width="1.7"/><path d="M3.5 20v-1.5A5.5 5.5 0 0 1 9 13h1a5.5 5.5 0 0 1 5.5 5.5V20M16 5.5a3 3 0 0 1 0 5.8M18 14a4.5 4.5 0 0 1 2.5 4v2" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/></svg>
        <span>Patients</span>
      </button>
      <button class="nav-item" id="trial-nav" type="button" title="Current trial: NCT-05891204">
        <svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><rect x="4" y="5" width="16" height="16" rx="2" stroke="currentColor" stroke-width="1.7"/><path d="M8 3v4m8-4v4M4 10h16m-8 3v5m-2.5-2.5h5" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/></svg>
        <span>Trial Registry</span>
      </button>
      <button class="nav-item" id="activity-nav" type="button">
        <svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><path d="M5 4.5h14A1.5 1.5 0 0 1 20.5 6v12a1.5 1.5 0 0 1-1.5 1.5H5A1.5 1.5 0 0 1 3.5 18V6A1.5 1.5 0 0 1 5 4.5Z" stroke="currentColor" stroke-width="1.7"/><path d="M7 9h10M7 12.5h10M7 16h6" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/></svg>
        <span>Audit Logs</span>
      </button>
      <button class="nav-item" id="settings-nav" type="button" title="Screening settings">
        <svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><path d="M12 15.2a3.2 3.2 0 1 0 0-6.4 3.2 3.2 0 0 0 0 6.4Z" stroke="currentColor" stroke-width="1.7"/><path d="m19.4 15 .1.1a1.8 1.8 0 0 1-2.5 2.5l-.1-.1a1.8 1.8 0 0 0-3 .9v.2a1.8 1.8 0 0 1-3.6 0v-.2a1.8 1.8 0 0 0-3-.9l-.1.1a1.8 1.8 0 0 1-2.5-2.5l.1-.1a1.8 1.8 0 0 0-.9-3H3.7a1.8 1.8 0 0 1 0-3.6h.2a1.8 1.8 0 0 0 .9-3l-.1-.1a1.8 1.8 0 0 1 2.5-2.5l.1.1a1.8 1.8 0 0 0 3-.9v-.2a1.8 1.8 0 0 1 3.6 0v.2a1.8 1.8 0 0 0 3 .9l.1-.1a1.8 1.8 0 0 1 2.5 2.5l-.1.1a1.8 1.8 0 0 0 .9 3h.2a1.8 1.8 0 0 1 0 3.6h-.2a1.8 1.8 0 0 0-.9 3Z" stroke="currentColor" stroke-width="1.4"/></svg>
        <span>Settings</span>
      </button>
    </nav>
    <main>
      <div id="dashboard">
      <section class="patient-bar" aria-label="Selected patient and screening verdict">
        <div class="patient-summary">
          <div class="patient-data">
            <div class="data-item"><svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><circle cx="12" cy="8" r="3.5" stroke="currentColor" stroke-width="1.7"/><path d="M5 20a7 7 0 0 1 14 0" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/></svg><span class="data-label">Patient:</span><span class="data-value" id="summary-patient">SUBJ-2049</span></div>
            <div class="data-item"><span class="data-label">Age:</span><span class="data-value" id="summary-age">62</span></div>
            <div class="data-item"><span class="data-label">Diagnosis:</span><span class="data-value" id="summary-diagnosis">Type 2 Diabetes Mellitus</span></div>
            <div class="data-item"><span class="data-label">eGFR:</span><span class="data-value" id="summary-egfr">52.0 mL/min/1.73m²</span></div>
            <div class="data-item"><span class="data-label">HbA1c:</span><span class="data-value" id="summary-hba1c">8.4%</span></div>
            <div class="data-item"><span class="data-label">Meds:</span><span class="data-value" id="summary-meds">Metformin, Ritonavir</span></div>
            <div class="data-item"><span class="data-label">Trial:</span><span class="data-value" id="summary-trial">NCT-05891204</span></div>
          </div>
          <span class="summary-divider" aria-hidden="true"></span>
          <button class="edit-profile" id="edit-profile" type="button" aria-label="Edit patient profile">
            <svg viewBox="0 0 24 24" width="14" height="14" fill="none" aria-hidden="true"><path d="m14 5 5 5M4 20l4.5-1 10.8-10.8a2.1 2.1 0 0 0-3-3L5.5 16 4 20Z" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/></svg>
            Edit profile
          </button>
        </div>
        <div class="verdict pending" id="verdict" aria-live="polite">
          <strong id="verdict-value">READY</strong>
          <span id="verdict-detail">Run screening to check eligibility</span>
        </div>
      </section>
      <div class="dashboard">
        <section class="panel guardrails-panel" aria-live="polite">
          <h2 class="panel-heading">
            <span class="heading-label"><svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><path d="M12 3 20 6v5c0 5-3.4 8.5-8 10-4.6-1.5-8-5-8-10V6l8-3Z" stroke="currentColor" stroke-width="1.7" stroke-linejoin="round"/><path d="m8.5 12 2.2 2.2 4.8-5" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/></svg>DETERMINISTIC GUARDRAILS</span>
            <button class="run-button" id="run-screening" type="button">Run screening</button>
          </h2>
          <p class="status-line" id="status" data-state="idle">Ready to evaluate when you start screening.</p>
          <div class="guardrail-group exclusions">
            <div class="group-title"><span class="group-icon">×</span>HARD EXCLUSIONS</div>
            <ul class="rule-list" id="exclusions-list"><li class="empty-state">No screening results yet. Run a screen to evaluate protocol exclusions.</li></ul>
          </div>
          <div class="guardrail-group warnings">
            <div class="group-title"><span class="group-icon">!</span>CLINICAL WARNINGS</div>
            <ul class="rule-list" id="warnings-list"><li class="empty-state">Protocol-specific monitoring warnings will appear here.</li></ul>
          </div>
        </section>
        <div class="right-column">
          <section class="panel citations-panel" aria-live="polite">
            <h2 class="panel-heading"><span class="heading-label"><svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><path d="M6 3.5h8l4 4V20a1 1 0 0 1-1 1H6a1 1 0 0 1-1-1V4.5a1 1 0 0 1 1-1Z" stroke="currentColor" stroke-width="1.7"/><path d="M14 3.5v5h5M8 13h8m-8 3.5h8" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"/></svg>PROTOCOL CITATIONS (HYBRID RAG)</span></h2>
            <ul class="citation-list" id="citations"><li class="empty-state">Relevant protocol sections will appear after screening.</li></ul>
          </section>
          <section class="panel rationale-panel" aria-live="polite">
            <h2 class="panel-heading">
              <span class="heading-label"><svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><path d="M4 12h2l2-6 4 12 3-9 2 3h3" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/></svg>LIVE CLINICAL RATIONALE</span>
              <span class="live-badge" id="live-badge">AWAITING SCREEN</span>
            </h2>
            <div id="rationale" role="status">Streamed clinical rationale will appear here after you run a screening.</div>
            <details class="activity" id="activity-details">
              <summary>Live activity log</summary>
              <div class="activity-content">
                <pre id="activity-log" role="log" aria-live="polite">Waiting for screening activity...</pre>
                <button class="clear-log" id="clear-log" type="button">Clear</button>
              </div>
            </details>
          </section>
        </div>
      </div>
      <p class="disclaimer" id="disclaimer">For research and workflow support only; not a substitute for clinical judgment.</p>
      </div>
      <section id="patients-view" class="patients-view" aria-labelledby="patients-title" hidden>
        <header class="patients-heading">
          <div>
            <p class="eyebrow">PATIENT OPERATIONS / SIMULATED DATA</p>
            <h1 id="patients-title">Patient Directory</h1>
            <p>Live demo feed with synthetic records only. Updates are simulated every five seconds and are not connected to a real patient system.</p>
          </div>
          <div class="feed-controls" aria-label="Synthetic patient feed controls">
            <div class="feed-status" id="patients-feed-status" data-state="connecting" role="status"><span id="patients-feed-label">Connecting to demo feed</span><span id="patients-updated"></span></div>
            <button class="feed-button start" id="start-feed" type="button">Start feed</button>
            <button class="feed-button stop" id="stop-feed" type="button">Stop feed</button>
          </div>
        </header>
        <section class="patient-metrics" aria-label="Patient overview">
          <div class="metric-card"><span class="metric-label">Current census</span><strong class="metric-value" id="metric-total">—</strong><span class="metric-note">Synthetic demo records</span></div>
          <div class="metric-card"><span class="metric-label">New admissions today</span><strong class="metric-value" id="metric-today">—</strong><span class="metric-note">Based on demo admission dates</span></div>
          <div class="metric-card"><span class="metric-label">Monitoring</span><strong class="metric-value" id="metric-monitoring">—</strong><span class="metric-note">Current demo status</span></div>
          <div class="metric-card"><span class="metric-label">In review</span><strong class="metric-value" id="metric-review">—</strong><span class="metric-note">Current demo status</span></div>
        </section>
        <section class="panel filter-panel" aria-label="Patient filters">
          <div class="patients-toolbar">
            <div><h2>Filter patients</h2><p>Choose age range, condition, and admission dates.</p></div>
            <button class="clear-filters" id="clear-patient-filters" type="button">Reset filters</button>
          </div>
          <div class="filter-grid">
            <label class="filter-control" for="filter-age-min">Minimum age<input id="filter-age-min" type="number" min="0" max="120" placeholder="Any"></label>
            <label class="filter-control" for="filter-age-max">Maximum age<input id="filter-age-max" type="number" min="0" max="120" placeholder="Any"></label>
            <label class="filter-control" for="filter-condition">Condition
              <select id="filter-condition"><option value="">All conditions</option><option>Asthma</option><option>COPD</option><option>Chronic Kidney Disease</option><option>Heart Failure</option><option>Hypertension</option><option>Pneumonia</option><option>Type 2 Diabetes</option></select>
            </label>
            <label class="filter-control" for="filter-admission-from">Admitted from<input id="filter-admission-from" type="date"></label>
            <label class="filter-control" for="filter-admission-to">Admitted to<input id="filter-admission-to" type="date"></label>
            <label class="filter-control" for="filter-status">Status<select id="filter-status"><option value="">All statuses</option><option>Monitoring</option><option>In review</option><option>Stable</option></select></label>
            <label class="filter-control" for="filter-care-unit">Care unit<select id="filter-care-unit"><option value="">All care units</option><option>Cardiology</option><option>Endocrinology</option><option>Internal Medicine</option><option>Nephrology</option><option>Pulmonology</option></select></label>
          </div>
          <p class="patients-count" id="patients-count" aria-live="polite">Waiting for the synthetic patient feed…</p>
        </section>
        <section class="panel table-panel" aria-label="Live patient records">
          <div class="table-scroll">
            <table class="patient-table">
              <thead><tr><th scope="col">Patient ID</th><th scope="col">Age</th><th scope="col">Condition</th><th scope="col">Admission date</th><th scope="col">Care unit</th><th scope="col">Status</th><th scope="col">Latest update</th></tr></thead>
              <tbody id="patients-table-body"><tr><td class="no-patients" colspan="7">Waiting for the synthetic patient feed…</td></tr></tbody>
            </table>
          </div>
        </section>
      </section>
      <section id="settings-view" class="settings-view" aria-labelledby="settings-title" hidden>
        <header><p class="eyebrow">PREFERENCES / THIS BROWSER</p><h1 id="settings-title">Settings</h1><p>Adjust how the synthetic patient directory behaves on this device.</p></header>
        <section class="panel settings-panel" aria-label="Patient directory preferences">
          <h2>Patient directory</h2>
          <p class="settings-intro">These preferences are saved in this browser and do not change clinical records.</p>
          <label class="setting-row" for="setting-auto-updates">
            <span class="setting-copy"><strong>Automatic feed updates</strong><span>Receive simulated patient events every five seconds. Turn off to pause the live connection.</span></span>
            <input id="setting-auto-updates" type="checkbox">
          </label>
          <label class="setting-row" for="setting-compact-rows">
            <span class="setting-copy"><strong>Compact patient rows</strong><span>Show more records at once in the patient table.</span></span>
            <input id="setting-compact-rows" type="checkbox">
          </label>
          <label class="setting-row" for="setting-24-hour">
            <span class="setting-copy"><strong>24-hour timestamps</strong><span>Use 24-hour local time for feed and patient activity timestamps.</span></span>
            <input id="setting-24-hour" type="checkbox">
          </label>
        </section>
        <aside class="settings-source"><strong>Data source:</strong> synthetic demo records only. No EHR or real patient system is connected. The feed resumes as soon as enabled, or the next time you open the Patients tab.</aside>
      </section>
    </main>
  </div>
  <dialog id="profile-dialog" aria-labelledby="profile-title">
    <div class="dialog-header"><h2 id="profile-title">Patient profile</h2><button class="close-dialog" id="close-profile" type="button" aria-label="Close profile">×</button></div>
    <form id="screen-form">
      <div class="form-grid">
        <div class="form-field"><label for="patient_id">Patient ID</label><input id="patient_id" value="SUBJ-2049" required></div>
        <div class="form-field"><label for="age">Age</label><input id="age" type="number" min="0" max="120" value="62" required></div>
        <div class="form-field wide"><label for="diagnosis">Diagnosis</label><input id="diagnosis" value="Type 2 Diabetes Mellitus" required></div>
        <div class="form-field"><label for="egfr">eGFR (mL/min/1.73m²)</label><input id="egfr" type="number" min="0" step="any" value="52" required></div>
        <div class="form-field"><label for="hba1c">HbA1c (%)</label><input id="hba1c" type="number" min="3" max="20" step="any" value="8.4" required></div>
        <div class="form-field"><label for="alt_uln_ratio">ALT (x ULN)</label><input id="alt_uln_ratio" type="number" min="0" step="any" value="1.2" required></div>
        <div class="form-field"><label for="trial_id">Trial ID</label><input id="trial_id" value="NCT-05891204" required></div>
        <div class="form-field wide"><label for="medications">Medications (comma separated)</label><textarea id="medications">Metformin, Ritonavir</textarea></div>
      </div>
      <div class="dialog-actions"><button id="cancel-profile" type="button">Cancel</button><button class="run-button" id="submit-button" type="submit">Run screening</button></div>
    </form>
  </dialog>
  <dialog id="patient-detail-dialog" class="patient-detail-dialog" aria-labelledby="patient-detail-title">
    <header class="detail-header">
      <div><p class="eyebrow">SYNTHETIC PATIENT SNAPSHOT</p><h2 id="patient-detail-title">Patient details</h2></div>
      <button class="close-dialog" id="close-patient-detail" type="button" aria-label="Close patient details">×</button>
    </header>
    <div class="detail-body">
      <div class="detail-overview">
        <span class="detail-chip" id="detail-age"></span>
        <span class="detail-chip" id="detail-condition"></span>
        <span class="detail-chip" id="detail-admission-date"></span>
        <span class="detail-chip" id="detail-status"></span>
      </div>
      <div class="detail-grid">
        <section class="detail-card">
          <h3>Admission context</h3>
          <dl><dt>Reason</dt><dd id="detail-admission-reason"></dd><dt>Care unit</dt><dd id="detail-care-unit"></dd><dt>Care team</dt><dd id="detail-care-team"></dd><dt>Disposition</dt><dd id="detail-disposition"></dd></dl>
        </section>
        <section class="detail-card"><h3>Clinical snapshot · vitals</h3><ul class="detail-list" id="detail-vitals"></ul></section>
        <section class="detail-card"><h3>Recent labs</h3><ul class="detail-list" id="detail-labs"></ul></section>
        <section class="detail-card">
          <h3>Medication, allergies & care progress</h3>
          <dl><dt>Medications</dt><dd id="detail-medications"></dd><dt>Allergies</dt><dd id="detail-allergies"></dd><dt>Latest event</dt><dd id="detail-latest-event"></dd><dt>Next demo action</dt><dd id="detail-next-action"></dd></dl>
        </section>
      </div>
      <p class="detail-disclaimer">All details are synthetic examples for UI demonstration only. They are not sourced from a medical record and must not be used for clinical decisions.</p>
    </div>
  </dialog>
  <script>
    const form = document.getElementById("screen-form");
    const button = document.getElementById("submit-button");
    const runButton = document.getElementById("run-screening");
    const status = document.getElementById("status");
    const verdict = document.getElementById("verdict");
    const verdictValue = document.getElementById("verdict-value");
    const verdictDetail = document.getElementById("verdict-detail");
    const exclusionsList = document.getElementById("exclusions-list");
    const warningsList = document.getElementById("warnings-list");
    const citations = document.getElementById("citations");
    const rationale = document.getElementById("rationale");
    const activityLog = document.getElementById("activity-log");
    const profileDialog = document.getElementById("profile-dialog");
    const liveBadge = document.getElementById("live-badge");
    const autoUpdatesSetting = document.getElementById("setting-auto-updates");
    const compactRowsSetting = document.getElementById("setting-compact-rows");
    const twentyFourHourSetting = document.getElementById("setting-24-hour");
    const startFeedButton = document.getElementById("start-feed");
    const stopFeedButton = document.getElementById("stop-feed");
    autoUpdatesSetting.checked = localStorage.getItem("pharmaAutoUpdates") !== "false";
    compactRowsSetting.checked = localStorage.getItem("pharmaCompactRows") === "true";
    twentyFourHourSetting.checked = localStorage.getItem("pharma24Hour") === "true";
    document.querySelector(".patient-table").classList.toggle("compact", compactRowsSetting.checked);
    let logEntries = [];
    let patientRecords = [];
    let patientFeedDate = "";
    let patientSocket = null;
    let patientReconnectTimer = null;
    let selectedPatientId = "";

    function updateFeedControls() {
      const running = autoUpdatesSetting.checked;
      startFeedButton.disabled = running;
      stopFeedButton.disabled = !running;
    }

    function stopPatientsFeed() {
      autoUpdatesSetting.checked = false;
      localStorage.setItem("pharmaAutoUpdates", "false");
      window.clearTimeout(patientReconnectTimer);
      if (patientSocket && patientSocket.readyState < WebSocket.CLOSING) {
        patientSocket.close(1000, "Stopped by user");
      }
      patientSocket = null;
      setPatientFeedStatus("paused", "LIVE FEED STOPPED");
      updateFeedControls();
    }

    function startPatientsFeed() {
      autoUpdatesSetting.checked = true;
      localStorage.setItem("pharmaAutoUpdates", "true");
      connectPatientsFeed();
      updateFeedControls();
    }

    function getPatient() {
      return {
        patient_id: document.getElementById("patient_id").value,
        age: Number(document.getElementById("age").value),
        diagnosis: document.getElementById("diagnosis").value,
        egfr: Number(document.getElementById("egfr").value),
        hba1c: Number(document.getElementById("hba1c").value),
        alt_uln_ratio: Number(document.getElementById("alt_uln_ratio").value),
        medications: document.getElementById("medications").value.split(",").map((item) => item.trim()).filter(Boolean),
        trial_id: document.getElementById("trial_id").value
      };
    }

    function updatePatientSummary(patient) {
      document.getElementById("summary-patient").textContent = patient.patient_id;
      document.getElementById("summary-age").textContent = patient.age;
      document.getElementById("summary-diagnosis").textContent = patient.diagnosis;
      document.getElementById("summary-egfr").textContent = `${patient.egfr.toFixed(1)} mL/min/1.73m²`;
      document.getElementById("summary-hba1c").textContent = `${patient.hba1c.toFixed(1)}%`;
      document.getElementById("summary-meds").textContent = patient.medications.join(", ") || "None listed";
      document.getElementById("summary-trial").textContent = patient.trial_id;
    }

    function appendLog(message) {
      const timestamp = new Date().toLocaleTimeString();
      logEntries.push(`[${timestamp}] ${message}`);
      logEntries = logEntries.slice(-500);
      activityLog.textContent = logEntries.join("\\n");
      activityLog.scrollTop = activityLog.scrollHeight;
    }

    function renderRules(list, messages, emptyMessage) {
      list.replaceChildren();
      if (!messages.length) {
        const item = document.createElement("li");
        item.className = "empty-state";
        item.textContent = emptyMessage;
        list.appendChild(item);
        return;
      }
      for (const message of messages) {
        const item = document.createElement("li");
        item.className = "rule-item";
        const marker = document.createElement("span");
        marker.className = "rule-chevron";
        marker.setAttribute("aria-hidden", "true");
        marker.textContent = "›";
        const text = document.createElement("span");
        text.textContent = message;
        item.append(marker, text);
        list.appendChild(item);
      }
    }

    function showView(viewName) {
      const viewIds = { dashboard: "dashboard", patients: "patients-view", settings: "settings-view" };
      for (const [name, id] of Object.entries(viewIds)) {
        document.getElementById(id).hidden = name !== viewName;
      }
      const navIds = { dashboard: "dashboard-nav", patients: "patients-nav", settings: "settings-nav" };
      const activeNav = document.getElementById(navIds[viewName] || navIds.dashboard);
      for (const item of document.querySelectorAll(".sidebar .nav-item")) {
        item.classList.remove("active");
        item.removeAttribute("aria-current");
      }
      activeNav.classList.add("active");
      activeNav.setAttribute("aria-current", "page");
      if (viewName === "patients") connectPatientsFeed();
    }

    function setPatientFeedStatus(state, label) {
      document.getElementById("patients-feed-status").dataset.state = state;
      document.getElementById("patients-feed-label").textContent = label;
    }

    function updatePatientMetrics() {
      document.getElementById("metric-total").textContent = patientRecords.length;
      document.getElementById("metric-today").textContent =
        patientRecords.filter((patient) => patient.admission_date === patientFeedDate).length;
      document.getElementById("metric-monitoring").textContent =
        patientRecords.filter((patient) => patient.status === "Monitoring").length;
      document.getElementById("metric-review").textContent =
        patientRecords.filter((patient) => patient.status === "In review").length;
    }

    function updatePatientsTimestamp(timestamp) {
      const updated = new Date(timestamp);
      document.getElementById("patients-updated").textContent = Number.isNaN(updated.getTime())
        ? ""
        : `Updated ${formatTime(updated)}`;
    }

    function formatTime(value) {
      return value.toLocaleTimeString([], {
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        hour12: !twentyFourHourSetting.checked
      });
    }

    function renderPatients() {
      const minAgeValue = document.getElementById("filter-age-min").value;
      const maxAgeValue = document.getElementById("filter-age-max").value;
      const minAge = minAgeValue === "" ? null : Number(minAgeValue);
      const maxAge = maxAgeValue === "" ? null : Number(maxAgeValue);
      const condition = document.getElementById("filter-condition").value;
      const admissionFrom = document.getElementById("filter-admission-from").value;
      const admissionTo = document.getElementById("filter-admission-to").value;
      const status = document.getElementById("filter-status").value;
      const careUnit = document.getElementById("filter-care-unit").value;
      const matches = patientRecords.filter((patient) =>
        (minAge === null || patient.age >= minAge) &&
        (maxAge === null || patient.age <= maxAge) &&
        (!condition || patient.condition === condition) &&
        (!admissionFrom || patient.admission_date >= admissionFrom) &&
        (!admissionTo || patient.admission_date <= admissionTo) &&
        (!status || patient.status === status) &&
        (!careUnit || patient.care_unit === careUnit)
      );
      const tableBody = document.getElementById("patients-table-body");
      tableBody.replaceChildren();
      if (!matches.length) {
        const row = document.createElement("tr");
        const cell = document.createElement("td");
        cell.className = "no-patients";
        cell.colSpan = 7;
        cell.textContent = patientRecords.length
          ? "No synthetic patients match these filters."
          : "Waiting for the synthetic patient feed…";
        row.appendChild(cell);
        tableBody.appendChild(row);
      }
      for (const patient of matches) {
        const row = document.createElement("tr");
        row.className = "patient-row";
        row.addEventListener("click", (event) => {
          if (!event.target.closest("button")) openPatientDetails(patient.patient_id);
        });
        const idCell = document.createElement("td");
        idCell.className = "patient-id";
        const patientLink = document.createElement("button");
        patientLink.className = "patient-link";
        patientLink.type = "button";
        patientLink.textContent = patient.patient_id;
        patientLink.addEventListener("click", () => openPatientDetails(patient.patient_id));
        idCell.appendChild(patientLink);
        row.appendChild(idCell);
        for (const value of [
          patient.age,
          patient.condition,
          new Date(`${patient.admission_date}T00:00:00`).toLocaleDateString(),
          patient.care_unit
        ]) {
          const cell = document.createElement("td");
          cell.textContent = value;
          row.appendChild(cell);
        }
        const statusCell = document.createElement("td");
        const statusBadge = document.createElement("span");
        statusBadge.className = `patient-status ${{Monitoring: "monitoring", Stable: "stable", "In review": "review"}[patient.status] || ""}`;
        statusBadge.textContent = patient.status;
        statusCell.appendChild(statusBadge);
        row.appendChild(statusCell);
        const eventCell = document.createElement("td");
        const eventLabel = document.createElement("span");
        eventLabel.className = "patient-event";
        eventLabel.textContent = patient.last_event;
        const eventTime = document.createElement("span");
        eventTime.className = "patient-time";
        const eventDate = new Date(patient.updated_at);
        eventTime.textContent = Number.isNaN(eventDate.getTime()) ? "" : formatTime(eventDate);
        eventCell.append(eventLabel, eventTime);
        row.appendChild(eventCell);
        tableBody.appendChild(row);
      }
      document.getElementById("patients-count").textContent =
        `Showing ${matches.length} of ${patientRecords.length} synthetic patients`;
      updatePatientMetrics();
      if (document.getElementById("patient-detail-dialog").open) renderPatientDetails();
    }

    function renderDetailList(listId, entries) {
      const list = document.getElementById(listId);
      list.replaceChildren();
      for (const [label, value] of entries) {
        const item = document.createElement("li");
        const name = document.createElement("span");
        name.textContent = label;
        const result = document.createElement("strong");
        result.textContent = value;
        item.append(name, result);
        list.appendChild(item);
      }
      if (!entries.length) {
        const item = document.createElement("li");
        item.textContent = "No demo values available";
        list.appendChild(item);
      }
    }

    function renderPatientDetails() {
      const patient = patientRecords.find((record) => record.patient_id === selectedPatientId);
      if (!patient) return;
      document.getElementById("patient-detail-title").textContent = patient.patient_id;
      document.getElementById("detail-age").textContent = `Age ${patient.age}`;
      document.getElementById("detail-condition").textContent = patient.condition;
      document.getElementById("detail-admission-date").textContent =
        `Admitted ${new Date(`${patient.admission_date}T00:00:00`).toLocaleDateString()}`;
      document.getElementById("detail-status").textContent = patient.status;
      document.getElementById("detail-admission-reason").textContent = patient.admission_reason;
      document.getElementById("detail-care-unit").textContent = patient.care_unit;
      document.getElementById("detail-care-team").textContent = patient.care_team;
      document.getElementById("detail-disposition").textContent = patient.disposition;
      document.getElementById("detail-medications").textContent = patient.medications.join(", ");
      document.getElementById("detail-allergies").textContent = patient.allergies.join(", ");
      document.getElementById("detail-latest-event").textContent = patient.last_event;
      document.getElementById("detail-next-action").textContent = patient.next_action;
      renderDetailList("detail-vitals", Object.entries(patient.vitals));
      renderDetailList(
        "detail-labs",
        patient.labs.map((lab) => [lab.test, lab.result])
      );
    }

    function openPatientDetails(patientId) {
      selectedPatientId = patientId;
      renderPatientDetails();
      document.getElementById("patient-detail-dialog").showModal();
    }

    function connectPatientsFeed() {
      if (!autoUpdatesSetting.checked) {
        setPatientFeedStatus("paused", "LIVE FEED PAUSED");
        return;
      }
      if (patientSocket && patientSocket.readyState < WebSocket.CLOSING) return;
      window.clearTimeout(patientReconnectTimer);
      setPatientFeedStatus("connecting", "Connecting to demo feed");
      const scheme = window.location.protocol === "https:" ? "wss:" : "ws:";
      patientSocket = new WebSocket(`${scheme}//${window.location.host}/ws/patients`);
      patientSocket.addEventListener("open", () => {
        setPatientFeedStatus("connected", "LIVE SYNTHETIC FEED");
        updateFeedControls();
      });
      patientSocket.addEventListener("message", (event) => {
        let message;
        try {
          message = JSON.parse(event.data);
        } catch (error) {
          setPatientFeedStatus("error", "Invalid patient-feed message");
          document.getElementById("patients-count").textContent = error.message;
          return;
        }
        if (message.type === "snapshot" && Array.isArray(message.patients)) {
          patientRecords = message.patients;
          patientFeedDate = message.today;
        } else if (message.type === "update" && message.patient) {
          const index = patientRecords.findIndex(
            (patient) => patient.patient_id === message.patient.patient_id
          );
          if (index === -1) patientRecords.push(message.patient);
          else patientRecords[index] = message.patient;
        } else {
          setPatientFeedStatus("error", "Unexpected patient-feed response");
          return;
        }
        updatePatientsTimestamp(message.updated_at);
        renderPatients();
      });
      patientSocket.addEventListener("close", () => {
        if (!autoUpdatesSetting.checked) {
          setPatientFeedStatus("paused", "LIVE FEED PAUSED");
          return;
        }
        setPatientFeedStatus("error", "Feed disconnected; reconnecting");
        patientReconnectTimer = window.setTimeout(connectPatientsFeed, 3000);
        updateFeedControls();
      });
      patientSocket.addEventListener("error", () => patientSocket.close());
    }

    function openProfile() {
      if (!profileDialog.open) profileDialog.showModal();
    }

    document.getElementById("edit-profile").addEventListener("click", openProfile);
    document.getElementById("dashboard-nav").addEventListener("click", (event) => {
      event.preventDefault();
      showView("dashboard");
    });
    document.getElementById("patients-nav").addEventListener("click", () => showView("patients"));
    document.getElementById("trial-nav").addEventListener("click", () => {
      showView("dashboard");
      openProfile();
      document.getElementById("trial_id").focus();
    });
    document.getElementById("activity-nav").addEventListener("click", () => {
      showView("dashboard");
      const details = document.getElementById("activity-details");
      details.open = true;
      details.scrollIntoView({ behavior: "smooth", block: "nearest" });
    });
    document.getElementById("settings-nav").addEventListener("click", () => {
      showView("settings");
    });
    for (const filter of document.querySelectorAll("#filter-age-min, #filter-age-max, #filter-condition, #filter-admission-from, #filter-admission-to")) {
      filter.addEventListener("input", renderPatients);
      filter.addEventListener("change", renderPatients);
    }
    for (const filter of document.querySelectorAll("#filter-status, #filter-care-unit")) {
      filter.addEventListener("change", renderPatients);
    }
    document.getElementById("clear-patient-filters").addEventListener("click", () => {
      for (const filter of document.querySelectorAll("#filter-age-min, #filter-age-max, #filter-condition, #filter-admission-from, #filter-admission-to, #filter-status, #filter-care-unit")) {
        filter.value = "";
      }
      renderPatients();
    });
    autoUpdatesSetting.addEventListener("change", () => {
      localStorage.setItem("pharmaAutoUpdates", String(autoUpdatesSetting.checked));
      if (autoUpdatesSetting.checked) {
        connectPatientsFeed();
      } else {
        window.clearTimeout(patientReconnectTimer);
        if (patientSocket && patientSocket.readyState < WebSocket.CLOSING) {
          patientSocket.close(1000, "Paused in settings");
        } else {
          setPatientFeedStatus("paused", "LIVE FEED PAUSED");
        }
      }
      updateFeedControls();
    });
    startFeedButton.addEventListener("click", startPatientsFeed);
    stopFeedButton.addEventListener("click", stopPatientsFeed);
    compactRowsSetting.addEventListener("change", () => {
      localStorage.setItem("pharmaCompactRows", String(compactRowsSetting.checked));
      document.querySelector(".patient-table").classList.toggle("compact", compactRowsSetting.checked);
    });
    twentyFourHourSetting.addEventListener("change", () => {
      localStorage.setItem("pharma24Hour", String(twentyFourHourSetting.checked));
      renderPatients();
    });
    document.getElementById("close-patient-detail").addEventListener("click", () => {
      document.getElementById("patient-detail-dialog").close();
    });
    document.getElementById("close-profile").addEventListener("click", () => profileDialog.close());
    document.getElementById("cancel-profile").addEventListener("click", () => profileDialog.close());
    profileDialog.addEventListener("click", (event) => {
      if (event.target === profileDialog) profileDialog.close();
    });
    updateFeedControls();

    document.getElementById("clear-log").addEventListener("click", () => {
      logEntries = [];
      appendLog("Activity log cleared.");
    });

    document.getElementById("run-screening").addEventListener("click", () => form.requestSubmit());

    form.addEventListener("submit", async (event) => {
      event.preventDefault();
      const patient = getPatient();
      updatePatientSummary(patient);
      profileDialog.close();
      button.disabled = true;
      runButton.disabled = true;
      button.textContent = "Screening…";
      runButton.textContent = "Screening…";
      status.textContent = "Screening...";
      status.dataset.state = "streaming";
      verdict.className = "verdict pending";
      verdictValue.textContent = "SCREENING";
      verdictDetail.textContent = "Evaluating patient against protocol";
      liveBadge.classList.add("streaming");
      liveBadge.textContent = "LIVE STREAMING";
      appendLog("Screening submitted.");
      renderRules(exclusionsList, [], "Checking deterministic exclusions...");
      renderRules(warningsList, [], "Checking protocol monitoring warnings...");
      citations.replaceChildren();
      rationale.textContent = "Connecting to screening services…";

      try {
        const response = await fetch("/screen/stream", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(patient)
        });
        appendLog(`Server responded with HTTP ${response.status}.`);
        if (!response.ok) {
          throw new Error(await response.text() || `Request failed (${response.status})`);
        }
        if (!response.body) {
          throw new Error("Streaming response is not available in this browser.");
        }

        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        let finished = false;
        let receivedDone = false;
        let streamError = "";
        while (!finished) {
          const { value, done } = await reader.read();
          buffer += decoder.decode(value || new Uint8Array(), { stream: !done });
          const events = buffer.split("\\n\\n");
          buffer = events.pop();
          for (const rawEvent of events) {
            const line = rawEvent.split("\\n").find((item) => item.startsWith("data: "));
            if (!line) continue;
            const message = JSON.parse(line.slice(6));
            if (message.type === "guardrails") {
              const isIneligible = message.data.rule_status === "INELIGIBLE";
              verdict.className = `verdict ${isIneligible ? "ineligible" : "eligible"}`;
              verdictValue.textContent = isIneligible ? "INELIGIBLE" : "POTENTIALLY ELIGIBLE";
              verdictDetail.textContent = isIneligible ? "Screening complete with exclusions" : "No hard exclusions detected";
              renderRules(exclusionsList, message.data.hard_exclusions, "No hard exclusions detected.");
              renderRules(warningsList, message.data.clinical_warnings, "No additional monitoring warnings.");
              appendLog(`Safety checks received: ${message.data.rule_status}; ${message.data.hard_exclusions.length} exclusion(s), ${message.data.clinical_warnings.length} warning(s).`);
            } else if (message.type === "citations") {
              citations.replaceChildren();
              for (const citation of message.data) {
                const item = document.createElement("li");
                item.className = "citation-card";
                const title = document.createElement("strong");
                title.textContent = citation;
                const description = document.createElement("span");
                description.textContent = "Retrieved from the study protocol for this screening.";
                item.append(title, description);
                citations.appendChild(item);
              }
              if (!message.data.length) citations.textContent = "No citations returned.";
              appendLog(`${message.data.length} protocol citation(s) received.`);
            } else if (message.type === "token") {
              if (rationale.textContent === "Connecting to screening services…") rationale.textContent = "";
              if (!rationale.textContent) appendLog("AI rationale is streaming.");
              rationale.textContent += message.data;
            } else if (message.type === "error") {
              streamError = message.data;
              rationale.textContent = message.data;
              appendLog(`AI provider error: ${message.data}`);
            } else if (message.type === "done") {
              finished = true;
              receivedDone = true;
            }
          }
          if (done) finished = true;
        }
        if (!receivedDone) {
          throw new Error("The response stream ended before screening completed.");
        }
        if (streamError) {
          throw new Error(streamError);
        }
        status.textContent = "Screening complete.";
        status.dataset.state = "complete";
        liveBadge.classList.remove("streaming");
        liveBadge.textContent = "SCREENING COMPLETE";
        appendLog("Screening completed.");
      } catch (error) {
        status.textContent = `Screening failed: ${error.message}`;
        status.dataset.state = "error";
        liveBadge.classList.remove("streaming");
        liveBadge.textContent = "STREAM ERROR";
        if (verdictValue.textContent === "SCREENING") {
          verdict.className = "verdict pending";
          verdictValue.textContent = "ERROR";
          verdictDetail.textContent = "Unable to complete screening";
        }
        appendLog(`Screening failed: ${error.message}`);
      } finally {
        button.disabled = false;
        runButton.disabled = false;
        button.textContent = "Run screening";
        runButton.textContent = "Run screening";
      }
    });
  </script>
</body>
</html>"""


async def stream_clinical_screening(patient: PatientProfile):
    guardrail_result = evaluate_hard_safety_rules(patient)
    yield (
        "data: "
        + json.dumps({"type": "guardrails", "data": guardrail_result})
        + "\n\n"
    )

    query = (
        f"{patient.trial_id} {patient.diagnosis} eGFR {patient.egfr} "
        f"HbA1c {patient.hba1c} medications {' '.join(patient.medications)}"
    )
    clauses = rag.search_protocols(query, top_k=3)
    citations = [
        f"{clause['trial_id']} | {clause['section']}" for clause in clauses
    ]
    yield "data: " + json.dumps({"type": "citations", "data": citations}) + "\n\n"

    protocol_context = "\n".join(
        f"[{clause['trial_id']} - {clause['section']}]: {clause['text']}"
        for clause in clauses
    )
    system_prompt = (
        "You are a Clinical Trial Screening & Pharmacovigilance Copilot. "
        "Never override deterministic hard_exclusions. "
        "Cite exact protocol sections like [Section 4.2 Exclusion Criteria]. "
        "Provide: 1) Final Eligibility Verdict, 2) Clinical Rationale, "
        "3) Required Next Steps / Labs."
    )
    user_payload = (
        f"Patient Profile: {patient.model_dump_json()}\n"
        f"Deterministic Guardrails: {json.dumps(guardrail_result)}\n"
        f"Protocol Clauses:\n{protocol_context}"
    )

    gemini_api_key = os.getenv("GEMINI_API_KEY")
    openai_api_key = os.getenv("OPENAI_API_KEY")
    if not gemini_api_key and not openai_api_key:
        yield (
            "data: "
            + json.dumps(
                {
                    "type": "token",
                    "data": (
                        "LLM synthesis is unavailable because GEMINI_API_KEY or "
                        "OPENAI_API_KEY is not configured. Deterministic guardrails and protocol "
                        "citations remain available."
                    ),
                }
            )
            + "\n\n"
        )
        yield 'data: {"type": "done"}\n\n'
        return

    if gemini_api_key:
        client = AsyncOpenAI(
            api_key=gemini_api_key,
            base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
        )
        model = os.getenv("GEMINI_MODEL", "gemini-4-hydrogen")
    else:
        client = AsyncOpenAI(api_key=openai_api_key)
        model = os.getenv("OPENAI_MODEL", "gpt-4o-mini")

    try:
        stream = await client.chat.completions.create(
            model=model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_payload},
            ],
            temperature=0.0,
            stream=True,
        )
        async for chunk in stream:
            token = chunk.choices[0].delta.content
            if token:
                yield "data: " + json.dumps({"type": "token", "data": token}) + "\n\n"
    except APIConnectionError:
        logger.exception("Could not connect to the configured AI provider.")
        yield (
            "data: "
            + json.dumps(
                {
                    "type": "error",
                    "data": "Could not connect to the AI provider. Check your internet connection and try again.",
                }
            )
            + "\n\n"
        )
        yield 'data: {"type": "done"}\n\n'
        return
    except APIStatusError as exc:
        logger.exception("The configured AI provider returned an API error.")
        yield (
            "data: "
            + json.dumps(
                {
                    "type": "error",
                    "data": (
                        f"The AI provider returned HTTP {exc.status_code}. "
                        "Check the configured API key, model, and provider quota."
                    ),
                }
            )
            + "\n\n"
        )
        yield 'data: {"type": "done"}\n\n'
        return
    except APIError:
        logger.exception("The configured AI provider request failed.")
        yield (
            "data: "
            + json.dumps(
                {
                    "type": "error",
                    "data": "The AI provider request failed. Check the server terminal for details.",
                }
            )
            + "\n\n"
        )
        yield 'data: {"type": "done"}\n\n'
        return

    yield 'data: {"type": "done"}\n\n'


@app.get("/screen/stream", response_class=HTMLResponse)
async def screening_page():
    return SCREENING_PAGE


@app.websocket("/ws/patients")
async def stream_demo_patients(websocket: WebSocket):
    await websocket.accept()
    patients = create_demo_patients()
    event_index = 0
    try:
        await websocket.send_json(
            {
                "type": "snapshot",
                "patients": patients,
                "today": date.today().isoformat(),
                "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }
        )
        while True:
            await asyncio.sleep(5)
            patient = patients[event_index % len(patients)]
            patient.update(PATIENT_FEED_EVENTS[event_index % len(PATIENT_FEED_EVENTS)])
            patient["updated_at"] = datetime.now(timezone.utc).isoformat(
                timespec="seconds"
            )
            await websocket.send_json(
                {
                    "type": "update",
                    "patient": dict(patient),
                    "updated_at": patient["updated_at"],
                }
            )
            event_index += 1
    except WebSocketDisconnect:
        logger.info("Synthetic patient feed client disconnected.")


@app.post("/screen/stream")
async def screen_patient_stream(patient: PatientProfile):
    return StreamingResponse(
        stream_clinical_screening(patient),
        media_type="text/event-stream",
    )
