SET 'pipeline.name' = '02-revenue-windows';
INSERT INTO revenue_windows
SELECT window_start, window_end, region,
       COUNT(*) AS order_count, CAST(SUM(amount) AS DECIMAL(10, 2)) AS revenue
FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
WHERE status = 'PAID'
GROUP BY window_start, window_end, region;
