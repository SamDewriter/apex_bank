from pyspark.sql.functions import col, lit, trim, upper, when
from pyspark.sql.types import StringType

from config.config import (
    BRONZE_ATM_PATH,
    BRONZE_CARD_PATH,
    BRONZE_INTERNET_BANKING_PATH,
    BRONZE_MOBILE_BANKING_PATH,
    BRONZE_POS_PATH,
    BRONZE_TRANSACTION_PATH,
    SILVER_TRANSACTION_PATH,
)
from utils.spark_session import create_spark_session

spark = create_spark_session()

UNIFIED_COLUMNS = [
    "transaction_id", "account_id", "customer_id", "transaction_type",
    "channel", "currency", "amount", "status", "transaction_timestamp",
    "source_system", "ingestion_timestamp", "ingestion_date", "batch_id",
]


def standardize_status(df):
    normalized = upper(trim(col("status")))
    return df.withColumn(
        "status",
        when(normalized.isin("SUCCESS", "SUCCESSFUL", "OK", "COMPLETED"), lit("SUCCESSFUL"))
        .when(normalized.isin("PENDING", "PROCESSING"), lit("PENDING"))
        .when(normalized.isin("FAILED", "DECLINED", "ERROR"), lit("FAILED"))
        .when(normalized.isin("REVERSED", "REFUNDED"), lit("REVERSED"))
        .otherwise(normalized),
    )


def to_unified(df, column_map, channel=None, source_system=None):
    select_exprs = []
    for target in UNIFIED_COLUMNS:
        if target == "channel" and channel is not None:
            select_exprs.append(lit(channel).alias("channel"))
        elif target == "source_system" and source_system is not None:
            select_exprs.append(lit(source_system).alias("source_system"))
        elif target in column_map:
            select_exprs.append(col(column_map[target]).alias(target))
        elif target in df.columns:
            select_exprs.append(col(target))
        else:
            select_exprs.append(lit(None).cast(StringType()).alias(target))
    return df.select(*select_exprs)


core = to_unified(
    spark.read.parquet(BRONZE_TRANSACTION_PATH),
    column_map={},
    source_system="core_banking_system",
)

mobile = to_unified(
    spark.read.parquet(BRONZE_MOBILE_BANKING_PATH),
    column_map={},
    channel="MOBILE_BANKING",
    source_system="mobile_banking",
)

internet = to_unified(
    spark.read.parquet(BRONZE_INTERNET_BANKING_PATH),
    column_map={},
    channel="INTERNET_BANKING",
    source_system="internet_banking",
)

# ATM/POS/card raw feeds only carry card_number, not account_id — treat
# card_number as the account linkage key for these channels.
atm = to_unified(
    spark.read.parquet(BRONZE_ATM_PATH),
    column_map={
        "transaction_id": "atm_txn_id",
        "account_id": "card_number",
        "transaction_type": "txn_type",
        "transaction_timestamp": "txn_timestamp",
    },
    channel="ATM",
    source_system="atm_network",
)

pos = to_unified(
    spark.read.parquet(BRONZE_POS_PATH),
    column_map={
        "transaction_id": "pos_txn_id",
        "account_id": "card_number",
        "transaction_timestamp": "txn_timestamp",
    },
    channel="POS",
    source_system="pos_network",
)

card = to_unified(
    spark.read.parquet(BRONZE_CARD_PATH),
    column_map={
        "transaction_id": "card_txn_id",
        "account_id": "card_number",
        "transaction_type": "merchant_category",
        "transaction_timestamp": "txn_timestamp",
    },
    channel="CARD",
    source_system="card_processing_system",
)

standardized = core
for channel_df in (mobile, internet, atm, pos, card):
    standardized = standardized.unionByName(channel_df)

standardized = standardize_status(standardized)

(
    standardized.write
        .mode("overwrite")
        .format("parquet")
        .save(SILVER_TRANSACTION_PATH + "_standardized")
)

print("Transaction standardization completed.")
