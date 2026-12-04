#!/usr/bin/env bash
# Illustrative least-privilege ACLs for a KRaft cluster with StandardAuthorizer.
# Replace principals/topic/group names to match deployed services.
# Run as a dedicated Kafka security administrator; review every grant.
set -euo pipefail
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:?Set KAFKA_BOOTSTRAP_SERVERS}"
CLI="${KAFKA_HOME:-/opt/kafka}/bin/kafka-acls.sh"

# Order intelligence producer: write only to the input topic.
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:order-intelligence   --operation Write --topic ai.order.intelligence

# Agentic runtime: consume only the intelligence topic and its own group;
# publish only the explicitly required output topics.
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:agentic-runtime   --operation Read --topic ai.order.intelligence
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:agentic-runtime   --operation Read --group agentic-runtime-events-v1
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:agentic-runtime   --operation Write --topic enterprise.ops.langgraph.pending-approval
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:agentic-runtime   --operation Write --topic enterprise.ops.langgraph.cases
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:agentic-runtime   --operation Write --topic enterprise.ops.agentic-runtime.dlq

# Approval service: read approval requests and write decisions only.
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:approval-service   --operation Read --topic enterprise.ops.langgraph.pending-approval
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:approval-service   --operation Read --group approval-service-v1
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:approval-service   --operation Write --topic enterprise.ops.approvals

# Outbox relay: write only to topics represented by its outbox allowlist.
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:outbox-relay   --operation Write --topic enterprise.ops.approvals
"$CLI" --bootstrap-server "$BOOTSTRAP" --add --allow-principal User:outbox-relay   --operation Write --topic enterprise.ops.actions.results

# Add Describe/DescribeConfigs or transactional-id permissions only when
# required by the exact client and tested workflow. Avoid broad Cluster:* grants.
