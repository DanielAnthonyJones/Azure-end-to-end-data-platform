"""Unit tests for LLM script"""

import json

import pandas as pd
import pytest
from llm_inference import (
    ALLOWED_EVIDENCE,
    REQUIRED_KEYS,
    SYSTEM_PROMPT,
    build_evidence,
    validate,
)

good_response = {
    "key_findings": ["Mean price is 1313.51 USD.", "Purchase intent is 50%."],
    "evidence_fields": ["ProductPrice", "PurchaseIntent"],
    "recommended_action": "Review pricing for this group.",
}


def test_build_evidence_computes_the_summary_in_code():
    records = pd.DataFrame(
        {
            "ProductID": [1, 2],
            "ProductCategory": ["Laptops", "Laptops"],
            "ProductBrand": ["Samsung", "Samsung"],
            "ProductPrice": [100.0, 300.0],
            "CustomerSatisfaction": [2, 4],
            "PurchaseIntent": [0, 1],
        }
    )
    evidence = build_evidence(records)
    assert evidence["summary_context"] == (
        "2 Samsung Laptops records: mean price 200.00 USD, mean satisfaction 3.00 out of 5, purchase intent 50%."
    )
    assert len(evidence["records"]) == 2


def test_validate_accepts_a_correct_reply():
    assert validate(json.dumps(good_response)) == good_response


@pytest.mark.parametrize(
    "bad_response",
    [
        "not a JSON",
        json.dumps(
            {k: v for k, v in good_response.items() if k != "recommended_action"}
        ),  # missing key
        json.dumps({**good_response, "extra": 1}),  # unexpected key
        json.dumps(
            {**good_response, "evidence_fields": ["CustomerReviewText"]}
        ),  # field not in the data
        json.dumps(
            {**good_response, "key_findings": ['A customer said "best laptop ever".']}
        ),  # invented quote
    ],
)
def test_validate_rejects_bad_replies(bad_response):
    with pytest.raises(ValueError):
        validate(bad_response)


def test_system_prompt_states_the_rules():
    assert "JSON" in SYSTEM_PROMPT
    assert "never invent" in SYSTEM_PROMPT
    assert str(ALLOWED_EVIDENCE) in SYSTEM_PROMPT
    for key in REQUIRED_KEYS:
        assert key in SYSTEM_PROMPT
