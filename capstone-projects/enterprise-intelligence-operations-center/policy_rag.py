"""Local policy retrieval for the operations-center teaching lab.

Uses TF-IDF sparse vectors as a transparent, offline retrieval baseline.
This is retrieval, not a generative model. Document authorization is applied
before indexing/querying; production identity and ACL integration is required.
"""
from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity

DEFAULT_CORPUS = Path(__file__).with_name("policy-knowledge")
CLEARANCE = {"PUBLIC": 0, "INTERNAL": 1, "RESTRICTED": 2}


def _parse_document(path: Path) -> dict[str, Any]:
    raw = path.read_text(encoding="utf-8")
    metadata: dict[str, str] = {}
    body = raw
    if raw.startswith("---\n"):
        _, frontmatter, body = raw.split("---\n", 2)
        for line in frontmatter.splitlines():
            if ":" in line:
                key, value = line.split(":", 1)
                metadata[key.strip()] = value.strip()
    return {
        "document_id": metadata.get("document_id", path.stem),
        "title": metadata.get("title", path.stem),
        "classification": metadata.get("classification", "INTERNAL").upper(),
        "version": metadata.get("version", "unknown"),
        "text": body.strip(),
    }


class PolicyRetriever:
    def __init__(self, corpus_dir: Path | str = DEFAULT_CORPUS, clearance: str = "INTERNAL"):
        self.corpus_dir = Path(corpus_dir)
        self.clearance = clearance.upper()
        if self.clearance not in CLEARANCE:
            raise ValueError("clearance must be PUBLIC, INTERNAL, or RESTRICTED")
        docs = [_parse_document(p) for p in sorted(self.corpus_dir.glob("*.md"))]
        # Enforce authorization before documents enter the searchable index.
        self.documents = [
            d for d in docs
            if d["classification"] in CLEARANCE
            and CLEARANCE[d["classification"]] <= CLEARANCE[self.clearance]
        ]
        self.vectorizer = TfidfVectorizer(stop_words="english", ngram_range=(1, 2))
        self.matrix = self.vectorizer.fit_transform([d["text"] for d in self.documents]) if self.documents else None

    def search(self, query: str, top_k: int = 3, min_score: float = 0.02) -> list[dict[str, Any]]:
        if not isinstance(query, str) or not query.strip():
            return []
        if top_k < 1:
            raise ValueError("top_k must be positive")
        if self.matrix is None:
            return []
        query_vector = self.vectorizer.transform([query])
        scores = cosine_similarity(query_vector, self.matrix).ravel()
        ranked = sorted(enumerate(scores), key=lambda item: item[1], reverse=True)
        results = []
        for index, score in ranked:
            if score < min_score:
                continue
            doc = self.documents[index]
            # Return a bounded, citation-friendly excerpt rather than the full document.
            paragraphs = [p.strip() for p in re.split(r"\n\s*\n", doc["text"]) if p.strip()]
            excerpt = max(paragraphs, key=lambda p: len(set(query.lower().split()) & set(p.lower().split())), default="")
            results.append({
                "documentId": doc["document_id"],
                "title": doc["title"],
                "version": doc["version"],
                "classification": doc["classification"],
                "score": round(float(score), 4),
                "excerpt": excerpt[:700],
            })
            if len(results) >= top_k:
                break
        return results


def event_policy_query(data: dict[str, Any]) -> str:
    signals = " ".join(str(s) for s in data.get("signals", []))
    return (
        f"Order classification {data.get('classification', '')}. "
        f"Human approval required {data.get('requiresHumanApproval', False)}. "
        f"Risk signals {signals}. order review approval fulfillment audit escalation data handling."
    )
