-- Replace YOUR_PROJECT_ID; run in an isolated demo project.
CREATE SCHEMA IF NOT EXISTS `YOUR_PROJECT_ID.cdc_portfolio_demo` OPTIONS(location='US');
CREATE TABLE IF NOT EXISTS `YOUR_PROJECT_ID.cdc_portfolio_demo.stage_changes` (
 order_id STRING, seq INT64, op STRING, customer_id STRING, amount_cents INT64
);
CREATE TABLE IF NOT EXISTS `YOUR_PROJECT_ID.cdc_portfolio_demo.order_state` (
 order_id STRING NOT NULL, last_seq INT64 NOT NULL, last_op STRING NOT NULL,
 customer_id STRING, amount_cents INT64, is_deleted BOOL NOT NULL
) CLUSTER BY order_id;
CREATE OR REPLACE VIEW `YOUR_PROJECT_ID.cdc_portfolio_demo.active_orders` AS
SELECT order_id, customer_id, amount_cents, last_seq
FROM `YOUR_PROJECT_ID.cdc_portfolio_demo.order_state` WHERE NOT is_deleted;
