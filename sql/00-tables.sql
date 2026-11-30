-- Loaded into every SQL Client session. No job starts until SELECT/INSERT.
SET 'execution.target' = 'remote';
SET 'rest.address' = 'jobmanager';
SET 'rest.port' = '8081';
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.attached' = 'false';
SET 'parallelism.default' = '1';
SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '5 s';
SET 'sql-client.execution.result-mode' = 'tableau';

CREATE TABLE orders (
  order_id STRING,
  region STRING,
  status STRING,
  amount DECIMAL(10, 2),
  event_time TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'orders',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-workshop-sql',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TABLE paid_orders (
  order_id STRING, region STRING, amount DECIMAL(10, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'paid-orders',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json', 'sink.delivery-guarantee' = 'at-least-once'
);

CREATE TABLE revenue_windows (
  window_start TIMESTAMP(3), window_end TIMESTAMP(3),
  region STRING, order_count BIGINT, revenue DECIMAL(10, 2)
) WITH (
  'connector' = 'kafka', 'topic' = 'revenue-windows',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json', 'json.timestamp-format.standard' = 'ISO-8601',
  'sink.delivery-guarantee' = 'at-least-once'
);

CREATE TABLE region_totals (
  region STRING, order_count BIGINT, revenue DECIMAL(10, 2),
  PRIMARY KEY (region) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka', 'topic' = 'region-totals',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json', 'value.format' = 'json'
);
