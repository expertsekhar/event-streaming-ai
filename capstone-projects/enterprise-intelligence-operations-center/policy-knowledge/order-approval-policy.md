---
document_id: POL-ORD-001
title: Order Approval and Risk Review Policy
classification: INTERNAL
version: 1.0
owner: Enterprise Operations
---
# Order Approval and Risk Review Policy

## High-value order review
Orders classified as HIGH_VALUE require authorized human review before fulfillment. The automated operations workflow may create a case, identify risk signals, and recommend a review queue. It must not approve, reject, release, or fulfill the order.

## Standard orders
STANDARD orders may be recommended for the standard-processing queue when required event fields are valid and no separate approval flag is present. The recommendation is not itself an authorization to execute a transaction.

## Audit evidence
Every case should retain its source event identifier, policy references consulted, risk rationale, approval requirement, and workflow version. Duplicate event delivery must be handled using stable identifiers and idempotent downstream processing.
