-- Phase 25: simulated order fixture required by the capstone action gateway.
-- This table contains synthetic records only; it is not an ERP integration.
BEGIN;
CREATE TABLE IF NOT EXISTS demo_orders (
    order_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO demo_orders(order_id,status,customer_id) VALUES
    ('order-demo-001','NEW','customer-demo-001'),
    ('order-demo-002','NEW','customer-demo-002')
ON CONFLICT (order_id) DO NOTHING;
COMMIT;
