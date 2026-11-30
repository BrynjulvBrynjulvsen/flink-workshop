-- Exercise 1: write an INSERT INTO paid_orders with order_id, region, amount.
-- Keep only status = 'PAID'. Use pipeline.name = '01-paid-orders'.
-- Remove this EXPLAIN when you add your INSERT.
EXPLAIN SELECT order_id, region, amount FROM orders;
