USE CATALOG berkley_claims;
-- CREATE SCHEMA IF NOT EXISTS poc_gwdm;          -- Simulates Old Silver (GWDM)
-- CREATE SCHEMA IF NOT EXISTS poc_bronze_bcr;    -- Simulates bcr_odyssey_production_2
-- CREATE SCHEMA IF NOT EXISTS poc_bronze_bam;    -- Simulates bam_odyssey_production_2
-- CREATE SCHEMA IF NOT EXISTS poc_new_silver;    -- New Silver (Odyssey standardized)
-- CREATE SCHEMA IF NOT EXISTS poc_harmonized;    -- Harmonized Silver (GWDM + Odyssey)
-- CREATE SCHEMA IF NOT EXISTS poc_gold;

-- 1. OLD SILVER: gwdm.dimclaim (1 row per Claim, has claim-level Deductible)
CREATE OR REPLACE TABLE poc_gwdm.dimclaim AS
SELECT * FROM VALUES
  ('GW_01', '1001', 'Closed', DATE '2026-01-10', 1000.00, 'John Doe'),
  ('GW_02', '1002', 'Open',   DATE '2026-02-15',  500.00, 'Jane Smith')
AS t(ou_code, claimnumber, claimstatus, lossdate, deductible_amt, insured_name);

-- 2. OLD SILVER: gwdm.dimclaimtransaction (Multiple transactions per Claim -> 1:M!)
CREATE OR REPLACE TABLE poc_gwdm.dimclaimtransaction AS
SELECT * FROM VALUES
  ('TXN_1', 'GW_01', '1001', 'Car Damage', 'Payment', 500.00,   0.00, DATE '2026-01-15'),
  ('TXN_2', 'GW_01', '1001', 'Injury',     'Payment', 300.00,   0.00, DATE '2026-01-20'),
  ('TXN_3', 'GW_01', '1001', 'Injury',     'Reserve',   0.00, 200.00, DATE '2026-01-20'),
  ('TXN_4', 'GW_02', '1002', 'Property',   'Payment', 100.00, 900.00, DATE '2026-02-20')
AS t(txn_id, ou_code, claimnumber, exposure_type, txn_type, paid_amt, reserve_amt, txn_date);

-- 3. BRONZE: BCR Odyssey (Notice colliding Clm_ID '1001', short codes, NULL reserve)
CREATE OR REPLACE TABLE poc_bronze_bcr.raw_claims AS
SELECT * FROM VALUES
  ('BCR_T1', 'BCR', '1001', 'CLSD', DATE '2026-01-12', 2000.00, 1000.00, NULL,   'Payment', DATE '2026-01-18', 'Alice Brown'),
  ('BCR_T2', 'BCR', '1005', 'OPN',  DATE '2026-03-01',  500.00,  250.00, 750.00, 'Payment', DATE '2026-03-05', 'Bob White')
AS t(rec_id, org_unit, clm_id, sts_cd, dt_loss, ded_amt, amt_paid, res_amt, pay_type, dt_txn, claimant_nm);

-- 4. BRONZE: BAM Odyssey
CREATE OR REPLACE TABLE poc_bronze_bam.raw_claims AS
SELECT * FROM VALUES
  ('BAM_T1', 'BAM', '900', 'C', DATE '2026-01-20', 1500.00, 300.00, 100.00, 'Payment', DATE '2026-01-25', 'Charlie Green')
AS t(rec_id, org_unit, clm_id, sts_cd, dt_loss, ded_amt, amt_paid, res_amt, pay_type, dt_txn, claimant_nm);