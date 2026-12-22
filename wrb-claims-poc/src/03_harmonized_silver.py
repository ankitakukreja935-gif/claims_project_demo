import os
import sys
import json

# Start from the script's folder and walk up until we find 'project_name' (the folder containing both 'src' and 'config')
start_dir = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
project_root = start_dir

while project_root != "/" and not os.path.isdir(os.path.join(project_root, "src")):
    project_root = os.path.dirname(project_root)

if project_root not in sys.path:
    sys.path.insert(0, project_root)

import json
from pyspark.sql import SparkSession, functions as F
from src.common.keys import add_surrogate_key

spark = SparkSession.builder.getOrCreate()
CATALOG = "berkley_claims"

with open(f"{project_root}/config/ou_mappings.json") as f:
    cfg = json.load(f)
status_expr = F.create_map([F.lit(x) for pair in cfg["status_map"].items() for x in pair])

# 1. Read Old Silver (GWDM) and align to canonical schema
gw_claim = spark.table(f"{CATALOG}.poc_gwdm.dimclaim")
gw_txn   = spark.table(f"{CATALOG}.poc_gwdm.dimclaimtransaction")

gw_harmonized = (
    gw_txn.join(gw_claim, on=["ou_code", "claimnumber"], how="inner")
    .select(
        F.lit("GUIDEWIRE").alias("source_system"),
        F.col("ou_code"),
        F.col("claimnumber").alias("claim_number"),
        F.col("txn_id"),
        F.coalesce(status_expr[F.col("claimstatus")], F.lit("UNKNOWN")).alias("claim_status"),
        F.col("lossdate").alias("loss_date"),
        F.col("txn_date"),
        F.col("txn_type"),
        F.col("deductible_amt").cast("decimal(18,2)"),
        F.col("paid_amt").cast("decimal(18,2)"),
        F.col("reserve_amt").cast("decimal(18,2)"),
        F.col("insured_name"),
    )
)
gw_harmonized = add_surrogate_key(gw_harmonized, ["source_system", "ou_code", "claim_number"], "claim_sk")

# 2. Union with New Silver (Odyssey)
odyssey_silver = spark.table(f"{CATALOG}.poc_new_silver.odyssey_claims")
harmonized_df = gw_harmonized.unionByName(odyssey_silver)

# 3. Write with Liquid Clustering (CLUSTER BY)
(
    harmonized_df.write.mode("overwrite")
    .clusterBy("ou_code", "loss_date")
    .saveAsTable(f"{CATALOG}.poc_harmonized.claims_unified")
)