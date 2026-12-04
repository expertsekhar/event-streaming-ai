---
document_id: POL-DATA-002
title: Operational Data Handling Policy
classification: INTERNAL
version: 1.0
owner: Information Governance
---
# Operational Data Handling Policy

## Data minimization
Use only the customer, order, and event attributes necessary for the operational decision. Avoid copying full customer records or sensitive personal information into prompts, logs, or case summaries.

## Access control
Retrieve only documents the requesting service identity is authorized to read. Apply document-level authorization before ranking or returning content; filtering after retrieval is not an adequate security boundary.

## Retention and traceability
Record document identifiers and versions used as evidence. Apply approved retention schedules to source documents, embeddings, retrieved passages, prompts, and audit records. Protect logs and indexes with role-based access controls.
