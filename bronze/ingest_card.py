from pyspark.sql.functions import current_date, current_timestamp, expr, input_file_name

from config.config import BRONZE_CARD_PATH, RAW_CARD_PATH
from config.schema import card_schema
from utils.spark_session import create_spark_session

spark = create_spark_session()

card_transactions = (
    spark.read
         .schema(card_schema)
         .parquet(RAW_CARD_PATH)
)

bronze_card = (
    card_transactions
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("ingestion_date", current_date())
        .withColumn("batch_id", expr("uuid()"))
        .withColumn("source_file", input_file_name())
)

(
    bronze_card.write
        .mode("append")
        .partitionBy("ingestion_date")
        .format("parquet")
        .save(BRONZE_CARD_PATH)
)

print("Card ingestion completed.")
