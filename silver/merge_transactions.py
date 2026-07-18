from config.config import SILVER_TRANSACTION_PATH
from utils.delta_utils import upsert_to_delta
from utils.spark_session import create_spark_session

spark = create_spark_session()

deduped = spark.read.parquet(SILVER_TRANSACTION_PATH + "_deduped")

# MERGE semantics make this idempotent across retries/replays and apply
# status transitions (Pending -> Successful -> Reversed) in place while
# keeping full history of the latest known state per transaction_id.
upsert_to_delta(
    spark,
    updates=deduped,
    target_path=SILVER_TRANSACTION_PATH,
    merge_keys=["transaction_id"],
    order_col="transaction_timestamp",
)

print("Incremental merge into Silver transactions completed.")
