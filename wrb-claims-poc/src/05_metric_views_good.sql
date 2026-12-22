-- ✅ GOOD PATTERN: Claim-Grain Metric View backed by pre-aggregated Gold table
CREATE OR REPLACE VIEW berkley_claims.poc_gold.mv_claim_summary
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: berkley_claims.poc_gold.fct_claim_summary
dimensions:
  - name: ou_code
    expr: source.ou_code
  - name: claim_number
    expr: source.claim_number
  - name: claim_status
    expr: source.claim_status
  - name: loss_date
    expr: source.loss_date
measures:
  - name: total_paid
    expr: SUM(source.total_paid_amt)
  - name: total_reserve
    expr: SUM(source.total_reserve_amt)
  - name: incurred_loss
    expr: SUM(source.total_paid_amt) + SUM(source.total_reserve_amt)
  - name: total_deductible_FIXED
    expr: SUM(source.deductible_amt)   -- Exact $1,000.00! Zero fan-out!
  - name: claim_count
    expr: COUNT(DISTINCT source.claim_sk)
$$;