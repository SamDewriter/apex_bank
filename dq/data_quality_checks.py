from pyspark.sql.functions import col
from pyspark.sql.functions import current_timestamp, unix_timestamp
from pyspark.sql.functions import max as spark_max

from config.config import SILVER_TRANSACTION_PATH
from utils.spark_session import create_spark_session

MANDATORY_FIELDS = ["transaction_id", "account_id", "amount", "status", "transaction_timestamp"]


def check_duplicates(df, key_columns):
    total = df.count()
    distinct = df.dropDuplicates(key_columns).count()
    return {"total": total, "distinct": distinct, "duplicates": total - distinct}


def check_missing_fields(df, fields):
    return {field: df.where(col(field).isNull()).count() for field in fields}


def check_invalid_amounts(df):
    return df.where(col("amount").isNull() | (col("amount") <= 0)).count()


def check_freshness(df, timestamp_column, max_lag_hours=24):
    row = df.select(
        spark_max(timestamp_column).alias("latest_record_at"),
        ((unix_timestamp(current_timestamp()) - unix_timestamp(spark_max(timestamp_column))) / 3600).alias("lag_hours"),
    ).first()

    if row["latest_record_at"] is None:
        return {"is_fresh": False, "latest_record_at": None, "lag_hours": None}

    return {
        "is_fresh": row["lag_hours"] <= max_lag_hours,
        "latest_record_at": str(row["latest_record_at"]),
        "lag_hours": row["lag_hours"],
    }


def run_transaction_quality_checks(spark):
    transactions = spark.read.format("delta").load(SILVER_TRANSACTION_PATH)

    return {
        "duplicates": check_duplicates(transactions, ["transaction_id"]),
        "missing_fields": check_missing_fields(transactions, MANDATORY_FIELDS),
        "invalid_amounts": check_invalid_amounts(transactions),
        "freshness": check_freshness(transactions, "transaction_timestamp"),
    }


if __name__ == "__main__":
    spark = create_spark_session()
    results = run_transaction_quality_checks(spark)
    for check_name, outcome in results.items():
        print(f"{check_name}: {outcome}")
