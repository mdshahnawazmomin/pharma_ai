# Clinical & Pharma GenAI Portfolio Project

Real-time Clinical Trial Eligibility and Pharmacovigilance Safety Copilot.
Protocol retrieval uses lightweight BM25 search, so the app does not download
or load local embedding or reranking models.

## Setup

```powershell
cd "C:\Users\mdsha\Desktop\Naresh_IT\AI Engineering\AI_LLM_PROJ\clinical-pharma-copilot"
.\pharma_venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

For Gemini, set a newly generated key and model in the same shell where you start Uvicorn. Remove any stale OpenAI key to avoid accidentally using it:

```powershell
Remove-Item Env:OPENAI_API_KEY -ErrorAction SilentlyContinue
$env:GEMINI_API_KEY = "your-gemini-api-key"
$env:GEMINI_MODEL = "gemini-4-hydrogen"
```

Alternatively, to use OpenAI:

```powershell
$env:OPENAI_API_KEY = "your-openai-api-key"
$env:OPENAI_MODEL = "gpt-4o-mini"
```

## Run

```powershell
uvicorn pharma_api:app --reload
```

Open <http://127.0.0.1:8000/screen/stream> for the browser application.
The Dashboard screens a patient and streams guardrails, protocol citations, and
rationale. The Patients tab displays clearly labeled synthetic demo records over
a WebSocket feed, with filters for age, condition, and admission date. Demo
records include overview metrics and synthetic admission, vitals, lab,
medication, allergy, care-team, and disposition details. The directory can also
filter by age, condition, admission date, status, and care unit; select a record
to open its detail view. Settings let you pause the simulated feed and adjust
table density and timestamp format. Demo records are not connected to a real
patient system. The same screening URL accepts POST requests for API clients, and
<http://127.0.0.1:8000/docs> provides the API documentation.

In a second terminal:

```powershell
cd C:\Users\mdsha\21_projects\clinical-pharma-copilot
.\pharma_venv\Scripts\Activate.ps1
python test_screening.py
```

API documentation: <http://127.0.0.1:8000/docs>

## Test

```powershell
pytest -q test_clinical_guardrails.py
```

## Files

- `clinical_guardrails.py`: deterministic lab and CYP3A4 DDI checks
- `protocol_rag.py`: lightweight BM25 protocol retrieval
- `pharma_api.py`: FastAPI and SSE streaming
- `test_screening.py`: live end-to-end patient screening client
- `test_clinical_guardrails.py`: focused guardrail tests
