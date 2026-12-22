-- BAD PATTERN: Summing a "1-side" attribute (deductible) on a "Many-side" fact (transactions)
CREATE OR REPLACE VIEW berkley_claims.poc_gold.mv_claims_fanout_bug
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: berkley_claims.poc_gold.fct_claim_transactions
joins:
  - name: claim
    source: berkley_claims.poc_gold.dim_claim
    on: source.claim_sk = claim.claim_sk
dimensions:
  - name: ou_code
    expr: source.ou_code
  - name: claim_number
    expr: claim.claim_number
  - name: txn_type
    expr: source.txn_type
measures:
  - name: total_paid
    expr: SUM(source.paid_amt)
  - name: total_deductible_BROKEN
    expr: SUM(claim.deductible_amt)   -- FAN-OUT! Counts $1,000 x 3 txns = $3,000!
$$;