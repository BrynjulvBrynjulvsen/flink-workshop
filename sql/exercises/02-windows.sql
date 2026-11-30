-- Exercise 2: fill in a 10-second event-time TUMBLE and publish to revenue_windows.
-- Group by window_start, window_end, region. Keep only PAID orders.
-- Columns: window_start, window_end, region, COUNT(*), SUM(amount).
-- Cast SUM(amount) to DECIMAL(10, 2) for this small workshop schema.
-- EXPLAIN your SELECT before adding INSERT INTO revenue_windows.
DESCRIBE orders;
