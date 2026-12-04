# Model / Agent Card — Order Risk Assistant

## Intended purpose
Prioritise enterprise orders for additional review using approved order context and policy evidence. It is decision support, not an autonomous credit, fraud, fulfilment or customer eligibility decision-maker.

## Intended users
Authorised operations and risk analysts. Access must be granted through enterprise identity and role controls.

## Inputs and data
Order event metadata, approved operational signals and policy excerpts. Treat event payloads and retrieved documents as untrusted. Use opaque subject references where possible. Do not include unnecessary direct identifiers in model context.

## Outputs
Structured risk level, evidence references, recommendation, uncertainty and human-review requirement. Outputs are recommendations and must pass schema validation and independent business-policy checks.

## Prohibited uses
- Autonomous irreversible action.
- Final adverse decisions about a person.
- Inferring sensitive personal traits.
- Bypassing approval, action-gateway or identity controls.
- Training or fine-tuning on production personal data without separate approval.

## Known limitations
Evaluation data is synthetic and limited. Rule-based or LLM-generated assessments may be incomplete, stale, biased or incorrect. Retrieval can miss relevant policy context. Model output may contain unsupported claims or be influenced by prompt injection.

## Human oversight
High-risk recommendations require a designated reviewer. Reviewers must see source evidence, uncertainty, policy version and model/prompt version. Overrides and reasons should be logged.

## Monitoring
Measure task success, evidence support, false positive/negative rates, override rate, latency, token/cost, policy violations, tool denials, drift and incidents. Define thresholds with business risk owners before deployment.

## Change management
Any model/provider, prompt, retrieval corpus, tool, policy, evaluation dataset or material infrastructure change triggers impact assessment and re-evaluation. Preserve immutable release identifiers and a rollback target.
