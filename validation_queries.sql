-- Inspect active order and tombstone totals (USD cents).
SELECT COUNTIF(NOT is_deleted) AS active_orders, COUNTIF(is_deleted) AS tombstones,
       SUM(IF(is_deleted,0,CAST(amount_cents AS NUMERIC)))/100 AS active_order_value_usd
FROM `YOUR_PROJECT_ID.cdc_portfolio_demo.order_state`;

-- Expected: zero duplicate target keys.
SELECT order_id,COUNT(*) AS copies
FROM `YOUR_PROJECT_ID.cdc_portfolio_demo.order_state`
GROUP BY order_id HAVING COUNT(*)>1;

-- Expected: zero inconsistent states.
SELECT * FROM `YOUR_PROJECT_ID.cdc_portfolio_demo.order_state`
WHERE is_deleted IS DISTINCT FROM (last_op='D')
OR (is_deleted AND (customer_id IS NOT NULL OR amount_cents IS NOT NULL))
OR (NOT is_deleted AND (customer_id IS NULL OR amount_cents IS NULL OR amount_cents<=0));
