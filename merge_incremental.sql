-- Load exactly one complete CDC batch into stage_changes before running.
-- One writer at a time; execute this script as a single BigQuery multi-statement query.
-- Stage columns are typed. CSV blank DELETE payloads must be imported as NULL.
CREATE TEMP TABLE events AS
SELECT DISTINCT order_id,seq,op,customer_id,amount_cents
FROM `YOUR_PROJECT_ID.cdc_portfolio_demo.stage_changes`;

ASSERT (
 SELECT COUNT(*)=0 FROM events
 WHERE order_id IS NULL OR NOT REGEXP_CONTAINS(order_id,r'^O[0-9]{3,10}$')
 OR seq IS NULL OR seq NOT BETWEEN 1 AND 999999999999999999
 OR op IS NULL OR op NOT IN ('I','U','D')
 OR (op='D' AND (customer_id IS NOT NULL OR amount_cents IS NOT NULL))
 OR (op IN ('I','U') AND (customer_id IS NULL
     OR NOT REGEXP_CONTAINS(customer_id,r'^C[0-9]{3,10}$')
     OR amount_cents IS NULL OR amount_cents NOT BETWEEN 1 AND 999999999999))
) AS 'Invalid CDC event';

ASSERT (
 SELECT COUNT(*)=0 FROM (SELECT order_id,seq FROM events GROUP BY order_id,seq HAVING COUNT(*)>1)
) AS 'Conflicting source events';
ASSERT (
 SELECT COUNT(*)=0 FROM (
 SELECT order_id FROM `YOUR_PROJECT_ID.cdc_portfolio_demo.order_state` GROUP BY order_id HAVING COUNT(*)>1)
) AS 'Duplicate target keys';
ASSERT (
 SELECT COUNT(*)=0 FROM events s JOIN `YOUR_PROJECT_ID.cdc_portfolio_demo.order_state` t
 ON s.order_id=t.order_id AND s.seq=t.last_seq
 WHERE s.op IS DISTINCT FROM t.last_op OR s.customer_id IS DISTINCT FROM t.customer_id
 OR s.amount_cents IS DISTINCT FROM t.amount_cents
) AS 'Conflicting replay';

MERGE `YOUR_PROJECT_ID.cdc_portfolio_demo.order_state` AS t
USING (
 SELECT * FROM events
 QUALIFY ROW_NUMBER() OVER(PARTITION BY order_id ORDER BY seq DESC)=1
) AS s
ON t.order_id=s.order_id
WHEN MATCHED AND s.seq>t.last_seq THEN
 UPDATE SET last_seq=s.seq,last_op=s.op,customer_id=s.customer_id,
 amount_cents=s.amount_cents,is_deleted=(s.op='D')
WHEN NOT MATCHED THEN
 INSERT(order_id,last_seq,last_op,customer_id,amount_cents,is_deleted)
 VALUES(s.order_id,s.seq,s.op,s.customer_id,s.amount_cents,s.op='D');
