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
from src.utils.dq_utils import assert_no_null_keys

spark = SparkSession.builder.getOrCreate()
CATALOG = "berkley_claims"

with open(f"{project_root}/config/ou_mappings.json") as f:
    cfg = json.load(f)

status_expr = F.create_map([F.lit(x) for pair in cfg["status_map"].items() for x in pair])

dfs = []
for src in cfg["odyssey_sources"]:
    raw_df = spark.table(f"{CATALOG}.{src['source_table']}")
    clean_df = (
        raw_df.select(
            F.lit("ODYSSEY").alias("source_system"),
            F.col("org_unit").alias("ou_code"),
            F.col("clm_id").alias("claim_number"),
            F.col("rec_id").alias("txn_id"),
            F.coalesce(status_expr[F.col("sts_cd")], F.lit("UNKNOWN")).alias("claim_status"),
            F.col("dt_loss").alias("loss_date"),
            F.col("dt_txn").alias("txn_date"),
            F.col("pay_type").alias("txn_type"),
            F.coalesce(F.col("ded_amt"), F.lit(0.0)).cast("decimal(18,2)").alias("deductible_amt"),
            F.coalesce(F.col("amt_paid"), F.lit(0.0)).cast("decimal(18,2)").alias("paid_amt"),
            F.coalesce(F.col("res_amt"), F.lit(0.0)).cast("decimal(18,2)").alias("reserve_amt"),
            F.col("claimant_nm").alias("insured_name"),
        )
    )
    dfs.append(clean_df)

odyssey_silver = dfs[0]
for d in dfs[1:]:
    odyssey_silver = odyssey_silver.unionByName(d)

odyssey_silver = add_surrogate_key(odyssey_silver, ["source_system", "ou_code", "claim_number"], "claim_sk")
assert_no_null_keys(odyssey_silver, ["claim_sk", "txn_id"], "poc_new_silver.odyssey_claims")

odyssey_silver.write.mode("overwrite").saveAsTable(f"{CATALOG}.poc_new_silver.odyssey_claims")