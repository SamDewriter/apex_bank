from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def upsert_to_delta(
    spark: SparkSession,
    updates: DataFrame,
    target_path: str,
    merge_keys: list,
    order_col: str,
) -> None:
    if not DeltaTable.isDeltaTable(spark, target_path):
        updates.write.format("delta").mode("overwrite").save(target_path)
        return

    target = DeltaTable.forPath(spark, target_path)
    merge_condition = " AND ".join(f"target.{key} = source.{key}" for key in merge_keys)

    (
        target.alias("target")
        .merge(updates.alias("source"), merge_condition)
        .whenMatchedUpdateAll(condition=f"source.{order_col} >= target.{order_col}")
        .whenNotMatchedInsertAll()
        .execute()
    )
