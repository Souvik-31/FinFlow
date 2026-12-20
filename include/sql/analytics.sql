SET search_path TO finflow_dw;

-- Calendar window on active customer days, including the current day.
WITH daily AS (
 SELECT customer_id, transaction_date, sum(amount_usd) AS spend
 FROM fact_transactions GROUP BY 1,2
)
SELECT *, sum(spend) OVER (PARTITION BY customer_id ORDER BY transaction_date
 RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW) AS spend_7d
FROM daily;

-- Shares use all categories before limiting.
WITH categories AS (
 SELECT category, sum(amount_usd) revenue, count(*) n
 FROM fact_transactions JOIN dim_merchants USING(merchant_id) GROUP BY category
)
SELECT *, n / sum(n) OVER () AS transaction_share,
 revenue / nullif(sum(revenue) OVER (),0) AS revenue_share
FROM categories ORDER BY revenue DESC, category LIMIT 5;

WITH baseline AS (
 SELECT txn_id, customer_id, amount_usd, avg(amount_usd) OVER w AS mean,
 stddev_samp(amount_usd) OVER w AS sigma
 FROM fact_transactions WINDOW w AS (PARTITION BY customer_id)
)
SELECT * FROM baseline WHERE amount_usd > mean + 3*sigma;

-- Latest attempt per day prevents retries from inflating the denominator.
WITH daily AS (
 SELECT DISTINCT ON(batch_date) batch_date, raw_total_count, loaded_quarantined
 FROM reconciliation_audit ORDER BY batch_date,run_id DESC
), reasons AS (
 SELECT batch_date,rejection_reason,count(*) n FROM quarantine_transactions GROUP BY 1,2
), ranked AS (
 SELECT *, dense_rank() OVER(PARTITION BY batch_date ORDER BY n DESC) AS position
 FROM reasons
)
SELECT batch_date, loaded_quarantined::numeric/nullif(raw_total_count,0) AS reject_rate,
 rejection_reason,n FROM daily LEFT JOIN ranked USING(batch_date)
WHERE position <= 3 OR position IS NULL ORDER BY batch_date,position,rejection_reason;
