from pathlib import Path

from policy_rag import PolicyRetriever, event_policy_query


def test_policy_retriever_returns_citable_policy_evidence():
    retriever = PolicyRetriever()
    results = retriever.search("high value order requires human review before fulfillment")
    assert results
    assert results[0]["documentId"] == "POL-ORD-001"
    assert results[0]["version"] == "1.0"
    assert results[0]["excerpt"]


def test_restricted_documents_are_excluded_before_indexing(tmp_path: Path):
    (tmp_path / "public.md").write_text(
        "---\ndocument_id: PUB-1\ntitle: Public\nclassification: PUBLIC\n---\nPublic information.",
        encoding="utf-8",
    )
    (tmp_path / "secret.md").write_text(
        "---\ndocument_id: SEC-1\ntitle: Secret\nclassification: RESTRICTED\n---\nSecret approval code.",
        encoding="utf-8",
    )
    retriever = PolicyRetriever(tmp_path, clearance="INTERNAL")
    assert [d["document_id"] for d in retriever.documents] == ["PUB-1"]


def test_event_query_includes_classification_and_signals():
    query = event_policy_query({
        "classification": "HIGH_VALUE",
        "requiresHumanApproval": True,
        "signals": ["amount_threshold"],
    })
    assert "HIGH_VALUE" in query
    assert "amount_threshold" in query
