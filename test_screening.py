import json
import urllib.request


URL = "http://127.0.0.1:8000/screen/stream"

patient_case = {
    "patient_id": "SUBJ-2049",
    "age": 62,
    "diagnosis": "Type 2 Diabetes Mellitus",
    "egfr": 52.0,
    "hba1c": 8.4,
    "alt_uln_ratio": 1.2,
    "medications": ["Metformin", "Ritonavir"],
    "trial_id": "NCT-05891204",
}

request = urllib.request.Request(
    URL,
    data=json.dumps(patient_case).encode("utf-8"),
    headers={"Content-Type": "application/json"},
)

with urllib.request.urlopen(request) as response:
    for raw_line in response:
        line = raw_line.decode("utf-8").strip()
        if not line.startswith("data: "):
            continue

        event = json.loads(line[6:])
        if event["type"] == "guardrails":
            print(
                "\n[Deterministic Guardrails]:",
                json.dumps(event["data"], indent=2),
            )
        elif event["type"] == "citations":
            print(
                "\n[Protocol Citations]:",
                ", ".join(event["data"]),
                "\n\n[Live Clinical Rationale]:\n",
                end="",
                flush=True,
            )
        elif event["type"] == "token":
            print(event["data"], end="", flush=True)
        elif event["type"] == "done":
            print("\n\n[Screening Complete]")
