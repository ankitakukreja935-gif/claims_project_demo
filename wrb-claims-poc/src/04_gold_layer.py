from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()
CATALOG = "berkley_claims"

h_df = spark.table(f"{CATALOG}.poc_harmonized.claims_unified")

# 1. Gold Dimension: dim_claim (1 row per claim_sk)
# Notice we EXCLUDE insured_name (PII) from the Metric View source to avoid masking conflicts
dim_claim = (
    h_df.select("claim_sk", "source_system", "ou_code", "claim_number", "claim_status", "loss_date", "deductible_amt")
    .dropDuplicates(["claim_sk"])
)
dim_claim.write.mode("overwrite").saveAsTable(f"{CATALOG}.poc_gold.dim_claim")

# 2. Gold Fact A: Transaction Grain (1 row per txn_id)
fct_txns = h_df.select("txn_id", "claim_sk", "ou_code", "txn_date", "txn_type", "paid_amt", "reserve_amt")
fct_txns.write.mode("overwrite").clusterBy("ou_code", "txn_date").saveAsTable(f"{CATALOG}.poc_gold.fct_claim_transactions")

# 3. Gold Fact B: Claim Grain (PRE-AGGREGATED to solve 1:M Fan-Out!)
fct_claim_summary = (
    h_df.groupBy("claim_sk", "source_system", "ou_code", "claim_number", "claim_status", "loss_date", "deductible_amt")
    .agg(
        F.sum("paid_amt").alias("total_paid_amt"),
        F.sum("reserve_amt").alias("total_reserve_amt"),
        F.count("txn_id").alias("txn_count")
    )
)
fct_claim_summary.write.mode("overwrite").clusterBy("ou_code", "loss_date").saveAsTable(f"{CATALOG}.poc_gold.fct_claim_summary")