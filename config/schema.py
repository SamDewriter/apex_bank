from pyspark.sql.types import *

transaction_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("account_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("transaction_timestamp", TimestampType(), True),
])

customer_schema = StructType([
    StructField("customer_id", StringType(), False),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("date_of_birth", DateType(), True),
    StructField("gender", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone_number", StringType(), True),
    StructField("national_id", StringType(), True),
    StructField("kyc_status", StringType(), True),
    StructField("country", StringType(), True),
    StructField("customer_since", DateType(), True),
    StructField("updated_at", TimestampType(), True),
])

account_schema = StructType([
    StructField("account_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("account_type", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("branch_id", StringType(), True),
    StructField("account_status", StringType(), True),
    StructField("opened_date", DateType(), True),
    StructField("updated_at", TimestampType(), True),
])

branch_schema = StructType([
    StructField("branch_id", StringType(), False),
    StructField("branch_name", StringType(), True),
    StructField("branch_code", StringType(), True),
    StructField("region", StringType(), True),
    StructField("country", StringType(), True),
    StructField("city", StringType(), True),
    StructField("address", StringType(), True),
])

atm_schema = StructType([
    StructField("atm_txn_id", StringType(), False),
    StructField("card_number", StringType(), True),
    StructField("atm_id", StringType(), True),
    StructField("txn_type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True),
    StructField("txn_timestamp", TimestampType(), True),
])

pos_schema = StructType([
    StructField("pos_txn_id", StringType(), False),
    StructField("merchant_id", StringType(), True),
    StructField("card_number", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True),
    StructField("txn_timestamp", TimestampType(), True),
])

card_schema = StructType([
    StructField("card_txn_id", StringType(), False),
    StructField("card_number", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True),
    StructField("txn_timestamp", TimestampType(), True),
])

mobile_banking_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("account_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("transaction_timestamp", TimestampType(), True),
])

internet_banking_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("account_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True),
    StructField("ip_address", StringType(), True),
    StructField("transaction_timestamp", TimestampType(), True),
])

exchange_rate_schema = StructType([
    StructField("rate_date", DateType(), False),
    StructField("base_currency", StringType(), False),
    StructField("target_currency", StringType(), False),
    StructField("rate", DoubleType(), False),
])
