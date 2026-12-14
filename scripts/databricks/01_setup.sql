-- Provision Databricks OpenSharing demo assets:
--   1. benchmark_scores: Parquet-mode baseline (DV off, v2Checkpoint/catalogManaged dropped, CDF on)
--   2. dv_cm_table: Modern Delta sharing table (Deletion Vectors ON, Column Mapping ON, CDF on, v2Checkpoint/catalogManaged dropped)
--   3. default_modern_table: Untouched Databricks UC default table (tests catalogManaged/v2Checkpoint handling)

CREATE CATALOG IF NOT EXISTS opensharing_demo
MANAGED LOCATION 'r2://databricks-explorer@<R2_ACCOUNT_ID>.r2.cloudflarestorage.com/opensharing';

CREATE SCHEMA IF NOT EXISTS opensharing_demo.core;

-- Variant A: Stripped Parquet-compatible baseline with Change Data Feed & History
CREATE OR REPLACE TABLE opensharing_demo.core.benchmark_scores (
  model STRING,
  score DOUBLE
)
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'false',
  'delta.enableChangeDataFeed' = 'true'
);

ALTER TABLE opensharing_demo.core.benchmark_scores DROP FEATURE v2Checkpoint;
ALTER TABLE opensharing_demo.core.benchmark_scores DROP FEATURE catalogManaged;

INSERT INTO opensharing_demo.core.benchmark_scores VALUES
  ('opensharing-eval-small', 0.87),
  ('opensharing-eval-medium', 0.92),
  ('opensharing-eval-large', 0.96);

-- Variant B: Live Deletion Vectors + Column Mapping + History + CDF
CREATE OR REPLACE TABLE opensharing_demo.core.dv_cm_table (
  id INT,
  model_name STRING,
  eval_score DOUBLE
)
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.enableChangeDataFeed' = 'true',
  'delta.columnMapping.mode' = 'name'
);

ALTER TABLE opensharing_demo.core.dv_cm_table DROP FEATURE v2Checkpoint;
ALTER TABLE opensharing_demo.core.dv_cm_table DROP FEATURE catalogManaged;

INSERT INTO opensharing_demo.core.dv_cm_table VALUES
  (1, 'alpha', 0.81),
  (2, 'deleted-row', 0.10),
  (3, 'gamma', 0.70);

UPDATE opensharing_demo.core.dv_cm_table
SET eval_score = 0.95
WHERE id = 3;

DELETE FROM opensharing_demo.core.dv_cm_table
WHERE id = 2;

-- Variant C: Untouched Databricks UC default table
CREATE OR REPLACE TABLE opensharing_demo.core.default_modern_table (
  id INT,
  model_name STRING,
  eval_score DOUBLE
)
TBLPROPERTIES (
  'delta.enableChangeDataFeed' = 'true',
  'delta.columnMapping.mode' = 'name'
);

INSERT INTO opensharing_demo.core.default_modern_table VALUES
  (1, 'alpha', 0.81),
  (2, 'deleted-row', 0.10),
  (3, 'gamma', 0.70);

UPDATE opensharing_demo.core.default_modern_table
SET eval_score = 0.95
WHERE id = 3;

DELETE FROM opensharing_demo.core.default_modern_table
WHERE id = 2;

CREATE SHARE IF NOT EXISTS agent_hub;
ALTER SHARE agent_hub ADD TABLE opensharing_demo.core.benchmark_scores WITH HISTORY;
ALTER SHARE agent_hub ADD TABLE opensharing_demo.core.dv_cm_table WITH HISTORY;
ALTER SHARE agent_hub ADD TABLE opensharing_demo.core.default_modern_table WITH HISTORY;

CREATE RECIPIENT IF NOT EXISTS opensharing_rs_test;
GRANT SELECT ON SHARE agent_hub TO RECIPIENT opensharing_rs_test;
