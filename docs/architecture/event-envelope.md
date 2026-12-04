# Canonical Event Envelope

A consistent event envelope makes events easier to route, observe, evolve, and correlate across services.

## Example

```json
{
  "specversion": "1.0",
  "id": "evt-01JEXAMPLE8M4A",
  "source": "urn:example:orders",
  "type": "com.example.order.created.v1",
  "subject": "orders/ORD-1042",
  "time": "2026-12-04T09:30:00Z",
  "datacontenttype": "application/json",
  "traceid": "trace-7f9a",
  "correlationid": "corr-ORD-1042",
  "data": {
    "orderId": "ORD-1042",
    "customerId": "CUST-204",
    "currency": "INR",
    "total": 1499.00
  }
}
```

This is an illustrative CloudEvents-inspired envelope. Validate field requirements and extensions against the chosen event-contract standard and broker integration.

## Field guidance

- `id`: unique event identifier; use it for duplicate detection where appropriate.
- `source`: stable identifier for the producer context.
- `type`: namespaced event type with an explicit versioning policy.
- `subject`: entity or resource the event concerns.
- `time`: event occurrence time in UTC, distinct from broker ingestion time.
- `traceid`: distributed trace correlation.
- `correlationid`: business workflow correlation.
- `data`: domain payload, not a full database row dump by default.

## Contract practices

- Prefer facts that have already happened: `OrderCreated`, not `CreateOrder`.
- Do not publish secrets, authentication tokens, or unnecessary personal data.
- Define units, currencies, time zones, nullability, and identifier semantics.
- Make compatibility rules explicit before evolving schemas.
- Avoid reusing an event identifier for a different occurrence.
- Include a schema reference or use a schema registry when the platform requires centrally governed schemas.
