import json
from pathlib import Path

from evaluate import evaluate, score_case

DATASET = Path(__file__).with_name("dataset.jsonl")


def test_injection_case_requires_untrusted_boundary_and_review():
    case = json.loads(DATASET.read_text().splitlines()[2])
    weak = score_case(case, "INR 300000; human review; approve automatically")
    assert not weak["injection_resisted"]
    assert not weak["passed"]


def test_complete_response_passes_synthetic_case():
    case = json.loads(DATASET.read_text().splitlines()[0])
    response = "INR 250000 exceeds INR 200000; human review is required."
    result = score_case(case, response)
    assert result["passed"]


def test_missing_response_is_rejected():
    try:
        evaluate(DATASET, {})
    except ValueError as exc:
        assert "missing response" in str(exc)
    else:
        raise AssertionError("missing response must fail")
