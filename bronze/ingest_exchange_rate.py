from datetime import date

import requests
from pyspark.sql.functions import current_date, current_timestamp, expr

from config.config import (
    BRONZE_EXCHANGE_RATE_PATH,
    EXCHANGE_RATE_API_URL,
    EXCHANGE_RATE_BASE_CURRENCY,
)
from config.schema import exchange_rate_schema
from utils.spark_session import create_spark_session

spark = create_spark_session()

response = requests.get(
    EXCHANGE_RATE_API_URL,
    params={"base": EXCHANGE_RATE_BASE_CURRENCY},
    timeout=30,
)
response.raise_for_status()
payload = response.json()
rate_date = date.fromisoformat(payload["date"])

rates = [
    (rate_date, EXCHANGE_RATE_BASE_CURRENCY, currency, float(rate))
    for currency, rate in payload["rates"].items()
]

exchange_rates = spark.createDataFrame(rates, schema=exchange_rate_schema)

bronze_exchange_rates = (
    exchange_rates
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", current_date())
        .withColumn("batch_id", expr("uuid()"))
)

(
    bronze_exchange_rates.write
        .mode("append")
        .partitionBy("ingestion_date")
        .format("parquet")
        .save(BRONZE_EXCHANGE_RATE_PATH)
)

print("Exchange rate ingestion completed.")
