"""Small, deterministic governance helpers for teaching and unit testing.

These helpers are not a consent-management platform, legal rules engine, DLP
scanner or production anonymisation service. Keep the allowlist conservative.
"""
from __future__ import annotations

import hashlib
import hmac
import re
from dataclasses import dataclass
from typing import Any

CLASSIFICATION_RANK = {"PUBLIC": 0, "INTERNAL": 1, "CONFIDENTIAL": 2, "RESTRICTED": 3}
EMAIL = re.compile(r"(?i)\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b")
PHONE = re.compile(r"(?<!\w)(?:\+?91[- .]?)?[6-9]\d{9}(?!\w)")
SECRET = re.compile(r"(?i)\b(api[_-]?key|access[_-]?token|password|secret)\s*[:=]\s*[^\s,;]+")


class GovernanceError(ValueError):
    pass


@dataclass(frozen=True)
class AssetMetadata:
    asset_id: str
    owner: str
    purpose: str
    classification: str
    personal_data: bool
    retention_policy_id: str
    schema_version: str

    def validate(self) -> None:
        for name, value in self.__dict__.items():
            if name != "personal_data" and (not isinstance(value, str) or not value.strip()):
                raise GovernanceError(f"{name} is required")
        if self.classification not in CLASSIFICATION_RANK:
            raise GovernanceError("unknown classification")
        if not isinstance(self.personal_data, bool):
            raise GovernanceError("personal_data must be boolean")


def may_flow(source_classification: str, target_max_classification: str) -> bool:
    """A lower-classified target cannot receive higher-classified data."""
    if source_classification not in CLASSIFICATION_RANK or target_max_classification not in CLASSIFICATION_RANK:
        raise GovernanceError("unknown classification")
    return CLASSIFICATION_RANK[source_classification] <= CLASSIFICATION_RANK[target_max_classification]


def redact_text(value: str) -> str:
    """Best-effort demonstration redaction; not a substitute for DLP."""
    value = EMAIL.sub("[REDACTED_EMAIL]", value)
    value = PHONE.sub("[REDACTED_PHONE]", value)
    value = SECRET.sub(lambda m: f"{m.group(1)}=[REDACTED_SECRET]", value)
    return value


def pseudonymous_reference(subject_id: str, key: bytes) -> str:
    """Stable keyed HMAC reference; protect/rotate key and assess linkability risk."""
    if not isinstance(subject_id, str) or not subject_id.strip():
        raise GovernanceError("subject_id is required")
    if not isinstance(key, bytes) or len(key) < 32:
        raise GovernanceError("HMAC key must contain at least 32 bytes")
    return hmac.new(key, subject_id.encode("utf-8"), hashlib.sha256).hexdigest()


def validate_ai_context(fields: dict[str, Any], allowed_fields: set[str]) -> dict[str, Any]:
    """Allowlist context fields; reject accidental over-sharing."""
    if not isinstance(fields, dict):
        raise GovernanceError("context must be an object")
    unexpected = set(fields) - allowed_fields
    if unexpected:
        raise GovernanceError(f"unapproved context fields: {', '.join(sorted(unexpected))}")
    return dict(fields)
