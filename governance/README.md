# Phase 21 — Enterprise data governance and privacy engineering

This module introduces a technology-neutral governance layer for the Event Streaming & AI platform.

## Architecture

```mermaid
flowchart LR
  A[ERP / CRM / IoT / SaaS] --> B[Event contracts and source identity]
  B --> C[Classification and purpose checks]
  C --> D[Kafka event backbone]
  D --> E[Stream processing / CDC]
  E --> F[Bronze / Silver / Gold lakehouse]
  F --> G[Catalog, quality and lineage]
  F --> H[Governed BI and AI retrieval]
  G --> I[Access, retention and audit policies]
  I --> H
  I --> J[Privacy rights workflow]
  J --> K[Deletion / restriction propagation]
```

## Contents

- `data-classification.yaml` — classification levels and metadata requirements.
- `data-contracts/order-event-v1.schema.json` — example event contract with opaque customer reference and purpose.
- `lineage/openlineage-event.example.json` — job/run/dataset lineage event.
- `retention/retention-policy.yaml` — illustrative asset retention policy structure.
- `privacy/` — deterministic teaching helpers and tests.

## Governance control plane

Every data asset should have an accountable owner and steward, declared purpose, source system, classification, personal-data flag, schema version, access policy, retention policy and review date. Treat the catalog as the system of record for metadata; do not rely on free-text descriptions alone.

Classification is a decision input, not an access control by itself. Enforce access at Kafka ACLs, lakehouse/catalog privileges, SQL views or row/column policies, API services, retrieval filters and model context construction. Apply least privilege at every hop.

## Streaming and event contracts

Use schema compatibility rules and versioned contracts. Reject or quarantine events that violate required fields, purpose, source identity or classification constraints. Keep raw payload access restricted; use opaque subject references in events where possible. Avoid copying full CRM/ERP profiles into Kafka messages.

## Lineage

Capture run, job, input dataset and output dataset metadata. Extend with source offsets, schema version, code version, classification and policy version where the lineage backend supports custom facets. Do not put personal data or secrets into lineage facets. OpenLineage defines run, job and dataset entities and lifecycle events; see the [OpenLineage specification](https://github.com/OpenLineage/OpenLineage/blob/main/spec/OpenLineage.md).

## Privacy rights and deletion

A production rights workflow should:
1. Authenticate the requester independently.
2. Verify identity with proportionate controls.
3. Determine whether the request is in scope and identify the applicable legal basis and exceptions with privacy/legal owners.
4. Discover systems and derived assets through catalog and lineage.
5. Place a controlled request with case ID, owner, deadlines and legal-hold checks.
6. Restrict processing while the request is assessed where required.
7. Execute approved correction, access, erasure or other action across source, stream, lakehouse, search/vector indexes, caches and downstream copies.
8. Address backups and restored copies using a documented process.
9. Retain only the minimum evidence permitted by the applicable retention schedule.
10. Notify the requester and close with auditable evidence.

Do not interpret a Kafka tombstone or a Delta DELETE as proof that personal data has been erased from all replicas, snapshots, backups, exports, caches and model-derived artefacts.

## India DPDP alignment

The Digital Personal Data Protection Act, 2023 and Digital Personal Data Protection Rules, 2025 are primary references for India-oriented privacy design. The Rules were notified on 14 November 2025 and include phased commencement. Check the official commencement notification, rules and corrigenda before mapping a control to a legal deadline or asserting that a provision is in force. This repository is engineering guidance, not legal advice or a compliance certification. See the [MeitY DPDP Rules page](https://www.meity.gov.in/documents/act-and-policies/digital-personal-data-protection-rules-2025-gDOxUjMtQWa) and [PIB notification summary](https://www.pib.gov.in/PressReleasePage.aspx?PRID=2190655&lang=1&reg=3).

## Operational scorecard

Track: catalogued asset coverage, owner/steward coverage, classified asset coverage, contract validation failures, lineage coverage, stale metadata, access review completion, retention execution evidence, privacy request age, deletion propagation status, and policy exceptions. Metrics should be aggregated and must not expose subject identifiers.

## Validation

Run the privacy helper tests from `governance/privacy`. Validate the JSON Schema with a Draft 2020-12 validator. YAML examples are templates and require policy-owner approval. No production data has been processed by these examples.
