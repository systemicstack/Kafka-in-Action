SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'pipeline.auto-watermark-interval' = '200 ms';
CREATE TABLE freezer_readings (
  reading_id STRING,
  observed_at TIMESTAMP(3),
  zone STRING,
  WATERMARK FOR observed_at AS observed_at - INTERVAL '15' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'freezer-readings',
  'properties.bootstrap.servers' = 'broker:9092',
  'properties.group.id' = 'freezer-summary-fresh',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);
CREATE TABLE freezer_summary (
  zone STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  reading_count BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'freezer-summary',
  'properties.bootstrap.servers' = 'broker:9092',
  'format' = 'json'
);
INSERT INTO freezer_summary
SELECT zone, window_start, window_end, COUNT(*)
FROM TABLE(TUMBLE(TABLE freezer_readings, DESCRIPTOR(observed_at), INTERVAL '5' MINUTE))
GROUP BY zone, window_start, window_end;
