import os

# ---------------------------------------------------------------------------
# Postgres (Core Banking System / Customer Information System)
# ---------------------------------------------------------------------------
POSTGRES_JDBC_URL = os.environ.get("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/apex_core")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "apex")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "")

CORE_BANKING_ACCOUNTS_TABLE = "core.accounts"
CUSTOMER_INFO_TABLE = "cis.customers"

# ---------------------------------------------------------------------------
# Raw landing zone (per channel)
# ---------------------------------------------------------------------------
RAW_TRANSACTION_PATH = "data/raw/transactions/*.parquet"
RAW_MOBILE_BANKING_PATH = "data/raw/mobile_banking/*.json"
RAW_INTERNET_BANKING_PATH = "data/raw/internet_banking/*.json"
RAW_ATM_PATH = "data/raw/atm/*.csv"
RAW_POS_PATH = "data/raw/pos/*.parquet"
RAW_CARD_PATH = "data/raw/card/*.parquet"
RAW_BRANCH_PATH = "data/raw/branch/*.csv"

EXCHANGE_RATE_API_URL = os.environ.get("EXCHANGE_RATE_API_URL", "https://api.exchangerate.host/latest")
EXCHANGE_RATE_BASE_CURRENCY = "USD"

# ---------------------------------------------------------------------------
# Bronze layer (raw, immutable, partitioned by ingestion date)
# ---------------------------------------------------------------------------
BRONZE_TRANSACTION_PATH = "data/bronze/transactions"
BRONZE_MOBILE_BANKING_PATH = "data/bronze/mobile_banking"
BRONZE_INTERNET_BANKING_PATH = "data/bronze/internet_banking"
BRONZE_ATM_PATH = "data/bronze/atm"
BRONZE_POS_PATH = "data/bronze/pos"
BRONZE_CARD_PATH = "data/bronze/card"
BRONZE_CUSTOMER_PATH = "data/bronze/customers"
BRONZE_ACCOUNT_PATH = "data/bronze/accounts"
BRONZE_BRANCH_PATH = "data/bronze/branch"
BRONZE_EXCHANGE_RATE_PATH = "data/bronze/exchange_rate"
BRONZE_PARTITION = "ingestion_date"

# ---------------------------------------------------------------------------
# Silver layer (validated, standardized, deduplicated, merged)
# ---------------------------------------------------------------------------
SILVER_TRANSACTION_PATH = "data/silver/transactions"
SILVER_CUSTOMER_PATH = "data/silver/customers"
SILVER_ACCOUNT_PATH = "data/silver/accounts"
SILVER_BRANCH_PATH = "data/silver/branch"

# ---------------------------------------------------------------------------
# Integration layer (unified, enriched, surrogate-keyed)
# ---------------------------------------------------------------------------
UNIFIED_TRANSACTION_PATH = "data/integration/unified_transactions"

# ---------------------------------------------------------------------------
# Gold layer (business-ready models)
# ---------------------------------------------------------------------------
GOLD_DIM_CUSTOMER_PATH = "data/gold/dim_customer"
GOLD_DIM_ACCOUNT_PATH = "data/gold/dim_account"
GOLD_DIM_BRANCH_PATH = "data/gold/dim_branch"
GOLD_DIM_DATE_PATH = "data/gold/dim_date"
GOLD_FACT_TRANSACTIONS_PATH = "data/gold/fact_transactions"
GOLD_DAILY_TRANSACTION_SUMMARY_PATH = "data/gold/daily_transaction_summary"
GOLD_CUSTOMER_360_PATH = "data/gold/customer_360"
GOLD_FRAUD_MONITORING_PATH = "data/gold/fraud_monitoring"
GOLD_REGULATORY_REPORTING_PATH = "data/gold/regulatory_reporting"

GOLD_DATE_RANGE_START = "2020-01-01"
GOLD_DATE_RANGE_END = "2030-12-31"

# ---------------------------------------------------------------------------
# Checkpoints / quarantine / metrics
# ---------------------------------------------------------------------------
CHECKPOINT_PATH = "checkpoints/transactions"
BAD_RECORDS_PATH = "data/quarantine"
DQ_METRICS_PATH = "data/dq_metrics"
