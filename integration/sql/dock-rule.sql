SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
CREATE TABLE dock_scans (
  scan_id STRING,
  door_id STRING,
  door_state STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'dock-events',
  'properties.bootstrap.servers' = 'broker:9092',
  'properties.group.id' = 'dock-rule-fresh',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);
CREATE TABLE dock_alerts (scan_id STRING, door_id STRING)
WITH (
  'connector' = 'kafka',
  'topic' = 'dock-alerts',
  'properties.bootstrap.servers' = 'broker:9092',
  'format' = 'json'
);
INSERT INTO dock_alerts
SELECT scan_id, door_id FROM dock_scans
WHERE door_state = 'BLOCKED';
