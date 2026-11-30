SET 'pipeline.name' = '01-paid-orders';
INSERT INTO paid_orders
SELECT order_id, region, amount
FROM orders
WHERE status = 'PAID';
