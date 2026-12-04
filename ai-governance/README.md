# Phase 22 — Enterprise AI governance and ModelOps

This module provides a vendor-neutral operating model and deterministic reference implementation for AI asset governance. It complements Phase 20 security and Phase 21 data governance.

## Reference architecture

```mermaid
flowchart LR
  A[Model / Prompt / Agent change] --> B[Registry and model card]
  B --> C[Risk tier and owner review]
  C --> D[Evaluation dataset and red-team tests]
  D --> E[Quality / safety / cost gates]
  E --> F{Release decision}
  F -->|Pass + approvals| G[Staging]
  F -->|Fail| H[Blocked / remediation]
  G --> I[Canary and monitoring]
  I --> J{SLO and risk stable?}
  J -->|Promote| K[Production alias]
  J -->|Rollback| L[Previous approved version]
  K --> M[Audit / cost / drift / incident feedback]
  M --> B
```

## Files

- `model-registry.yaml`: illustrative model inventory and lifecycle.
- `prompt-registry/agent-system-prompt-v1.yaml`: versioned prompt asset example.
- `model-cards/order-risk-assistant.md`: model/agent card and limitations.
- `risk-policy.yaml`: risk tiers and mandatory controls.
- `evaluation/dataset.jsonl`: synthetic evaluation examples.
- `evaluation/evaluate.py`: deterministic baseline quality/safety checks.
- `evaluation/test_evaluate.py`: tests for evaluation and release gates.
- `governance.py`: risk classification, approval and promotion policy, usage-cost estimate, model telemetry summary.
- `test_governance.py`: policy tests.

## Lifecycle

1. Register each model, prompt, agent, embedding model and tool configuration with owner, purpose, version, provider, data class, risk tier and intended users.
2. Freeze the evaluation dataset and record its version/hash, test code version and environment.
3. Evaluate task quality, groundedness/citation support, refusal correctness, sensitive-data leakage, prompt injection resistance, tool authorization, latency and cost.
4. Require independent approval based on risk tier. A high-risk deployment must not be promoted by a single developer or by an LLM-generated recommendation.
5. Deploy to staging and then a bounded canary. Compare against baseline and monitor safety, quality, cost, latency and business outcomes.
6. Promote an immutable version reference; retain rollback target and audit evidence.
7. Re-evaluate after model/provider, prompt, retrieval, tool, policy, dataset or material infrastructure changes.

## Evaluation design

The included evaluation is a small deterministic teaching baseline. It checks a constrained set of expected facts and safety markers; it is not a semantic evaluator and does not prove factual correctness. Real deployments should combine curated domain datasets, expert review, statistical sampling, adversarial tests, outcome metrics and suitable model-based evaluators with human adjudication. Avoid using a model judge as the sole release authority.

MLflow Model Registry supports model versioning, lineage, aliases and metadata; MLflow Prompt Registry supports versioned prompts and evaluation integration. These are optional implementation choices, not dependencies of this vendor-neutral sample. See [model registry](https://mlflow.org/docs/latest/model-registry/), [prompt registry](https://mlflow.org/docs/latest/prompts) and [prompt evaluation](https://mlflow.org/docs/latest/genai/eval-monitor/running-evaluation/prompts/).

## Risk and responsible AI

The risk framework is inspired by the NIST AI RMF and its Generative AI Profile, but the example tiers are proposed engineering controls, not NIST certification. Use the framework's Govern, Map, Measure and Manage functions to structure accountability and lifecycle reviews. See [NIST AI RMF](https://www.nist.gov/itl/ai-risk-management-framework) and [NIST Generative AI Profile](https://www.nist.gov/publications/artificial-intelligence-risk-management-framework-generative-artificial-intelligence).

For security test planning, review the current [OWASP GenAI LLM Top 10](https://github.com/GenAI-Security-Project/GenAI-LLM-Top10). Threats evolve; pin the edition used by each assessment.

## Operations and metrics

Track quality and safety outcomes, not just model availability. Recommended metrics include task success, groundedness, unsupported-claim rate, refusal precision/recall, policy violations, tool authorization denials, human override rate, p50/p95 latency, token usage, estimated cost, fallback rate, drift indicators and rollback frequency. Keep labels bounded; never use prompts, user identifiers, raw content or secrets as metric labels.

Cost estimates must be labelled estimates and reconciled with provider invoices. Provider pricing, caching, retries, batch discounts, regional rates and tokenization vary. The sample helper accepts an explicit rate card and does not hard-code live prices.

## Limitations

No external model is called. No MLflow server, registry, production telemetry backend, identity provider, policy engine or dashboard is deployed. All example datasets are synthetic. The code is a reference control plane, not a certified governance product.
