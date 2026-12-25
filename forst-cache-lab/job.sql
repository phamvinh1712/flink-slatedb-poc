SET 'pipeline.name' = 'forst-cache-thrash';
SET 'parallelism.default' = '1';
SET 'table.exec.mini-batch.enabled' = 'false';
SET 'execution.checkpointing.interval' = '60s';

CREATE TABLE src (
  k BIGINT,
  payload STRING
) WITH (
  'connector' = 'datagen',
  'rows-per-second' = '9000',
  'fields.k.kind' = 'random',
  'fields.k.min' = '0',
  'fields.k.max' = '400000',
  'fields.payload.length' = '400'
);

CREATE TABLE sink (
  k BIGINT,
  c BIGINT,
  p STRING
) WITH ('connector' = 'blackhole');

INSERT INTO sink
SELECT k, COUNT(*), MAX(payload) FROM src GROUP BY k;
