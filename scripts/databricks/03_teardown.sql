-- Run immediately after `scripts/databricks/02_run_capture.sh` succeeds
-- to ensure zero ongoing Databricks storage or compute spend.

DROP SHARE IF EXISTS agent_hub;
DROP RECIPIENT IF EXISTS opensharing_rs_test;
DROP TABLE IF EXISTS opensharing_demo.core.benchmark_scores;
DROP TABLE IF EXISTS opensharing_demo.core.dv_cm_table;
DROP TABLE IF EXISTS opensharing_demo.core.default_modern_table;
DROP VOLUME IF EXISTS opensharing_demo.core.eval_corpus;
DROP SCHEMA IF EXISTS opensharing_demo.core CASCADE;
DROP CATALOG IF EXISTS opensharing_demo CASCADE;
