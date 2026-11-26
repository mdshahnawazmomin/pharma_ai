from collections import Counter
import math
from typing import Dict, List


class ClinicalProtocolRAG:
    def __init__(self):
        self.clauses: List[Dict] = []
        self.term_frequencies: List[Counter] = []
        self.document_frequencies: Counter = Counter()
        self.document_lengths: List[int] = []
        self.average_document_length = 0.0

    def ingest_protocols(self, protocol_records: List[Dict]) -> None:
        if not protocol_records:
            raise ValueError("At least one protocol record is required.")

        self.clauses = protocol_records
        corpus = [
            f"{record['trial_id']} {record['section']}: {record['text']}"
            for record in self.clauses
        ]
        tokenized = [document.lower().split() for document in corpus]
        self.term_frequencies = [Counter(document) for document in tokenized]
        self.document_frequencies = Counter(
            token for document in tokenized for token in set(document)
        )
        self.document_lengths = [len(document) for document in tokenized]
        self.average_document_length = sum(self.document_lengths) / len(
            self.document_lengths
        )

    def search_protocols(
        self, query: str, top_k: int = 3, candidate_k: int = 8
    ) -> List[Dict]:
        if not self.clauses:
            raise RuntimeError("Protocols have not been ingested.")

        query_tokens = query.lower().split()
        document_count = len(self.clauses)
        average_length = self.average_document_length or 1.0
        bm25_scores = []
        for frequencies, document_length in zip(
            self.term_frequencies, self.document_lengths
        ):
            score = 0.0
            length_normalization = 1.5 * (
                1.0 - 0.75 + 0.75 * document_length / average_length
            )
            for token in query_tokens:
                frequency = frequencies.get(token, 0)
                if frequency == 0:
                    continue
                document_frequency = self.document_frequencies[token]
                inverse_document_frequency = math.log1p(
                    (document_count - document_frequency + 0.5)
                    / (document_frequency + 0.5)
                )
                score += (
                    inverse_document_frequency
                    * frequency
                    * 2.5
                    / (frequency + length_normalization)
                )
            bm25_scores.append(score)

        ranked_ids = sorted(
            range(len(self.clauses)),
            key=lambda index: bm25_scores[index],
            reverse=True,
        )
        return [
            self.clauses[index]
            for index in ranked_ids[: min(candidate_k, len(self.clauses))][:top_k]
        ]
