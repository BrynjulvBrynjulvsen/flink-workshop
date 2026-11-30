SET 'pipeline.name' = '03-region-totals';
INSERT INTO region_totals
SELECT region, COUNT(*) AS order_count, CAST(SUM(amount) AS DECIMAL(10, 2)) AS revenue
FROM orders
WHERE status = 'PAID'
GROUP BY region;
