-- Run with: docker exec -it esai-postgres psql -U app -d orders
INSERT INTO public.orders (customer_id, amount, currency, status)
VALUES ('CUST-2001', 12500.00, 'INR', 'CREATED');

UPDATE public.orders
SET status = 'CONFIRMED', updated_at = CURRENT_TIMESTAMP
WHERE customer_id = 'CUST-2001';

DELETE FROM public.orders
WHERE customer_id = 'CUST-2001';
