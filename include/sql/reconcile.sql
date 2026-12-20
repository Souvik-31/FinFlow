WITH actual AS (
 SELECT count(*) AS facts, coalesce(sum(amount_usd),0) AS dollars,
 (SELECT count(*) FROM finflow_dw.quarantine_transactions
  WHERE batch_date=%(batch_date)s) AS rejects
 FROM finflow_dw.fact_transactions WHERE batch_date=%(batch_date)s
), controls AS (
 SELECT *, dollars - %(raw_valid_amount_usd)s::numeric AS delta FROM actual
)
INSERT INTO finflow_dw.reconciliation_audit
(batch_date,status,raw_total_count,duplicate_count,valid_count,quarantined_count,
 loaded_count,loaded_quarantined,raw_valid_amount_usd,loaded_fact_amount_usd,discrepancy)
SELECT %(batch_date)s,
 CASE WHEN abs(delta)<=0.01 AND facts=%(valid_count)s AND rejects=%(quarantined_count)s
 AND %(raw_total_count)s=%(valid_count)s+%(quarantined_count)s+%(duplicate_count)s
 THEN 'PASSED' ELSE 'FAILED' END,
 %(raw_total_count)s,%(duplicate_count)s,%(valid_count)s,%(quarantined_count)s,
 facts,rejects,%(raw_valid_amount_usd)s::numeric,dollars,delta FROM controls
RETURNING status,run_id,discrepancy;
