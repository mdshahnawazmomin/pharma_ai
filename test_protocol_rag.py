import sys

import pytest

from protocol_rag import ClinicalProtocolRAG


def test_search_returns_most_relevant_protocol_clause_first():
    rag = ClinicalProtocolRAG()
    rag.ingest_protocols(
        [
            {
                "trial_id": "TRIAL-1",
                "section": "Renal Monitoring",
                "text": "Monitor serum creatinine biweekly for moderate renal impairment.",
            },
            {
                "trial_id": "TRIAL-1",
                "section": "Washout",
                "text": "Prior GLP-1 therapy requires a 28-day washout.",
            },
        ]
    )

    results = rag.search_protocols("moderate renal impairment creatinine", top_k=1)

    assert results[0]["section"] == "Renal Monitoring"


def test_ingestion_and_search_do_not_load_neural_model_libraries():
    neural_modules = {"sentence_transformers", "faiss", "torch"}
    loaded_before = neural_modules.intersection(sys.modules)
    rag = ClinicalProtocolRAG()
    rag.ingest_protocols(
        [{"trial_id": "TRIAL-1", "section": "Eligibility", "text": "Adults only."}]
    )
    rag.search_protocols("adult eligibility")

    assert not (neural_modules - loaded_before).intersection(sys.modules)


def test_search_requires_ingested_protocols():
    with pytest.raises(RuntimeError, match="Protocols have not been ingested"):
        ClinicalProtocolRAG().search_protocols("eligibility")
