from pyspark.sql import DataFrame, SparkSession

from config.config import POSTGRES_JDBC_URL, POSTGRES_PASSWORD, POSTGRES_USER


def read_postgres_table(
    spark: SparkSession,
    table: str,
    incremental_column: str = None,
    watermark: str = None,
) -> DataFrame:
    df = (
        spark.read.format("jdbc")
        .option("url", POSTGRES_JDBC_URL)
        .option("dbtable", table)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
    )

    if incremental_column and watermark:
        df = df.where(f"{incremental_column} > '{watermark}'")

    return df
