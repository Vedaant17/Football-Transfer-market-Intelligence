# transformations/build_gold_transfer_activity.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import count

spark = (
    SparkSession.builder
    .appName("GoldTransferActivity")
    .getOrCreate()
)

silver_df = spark.read.parquet(
    "/app/data/silver/transfers"
)

gold_df = (
    silver_df
    .groupBy("to_club")
    .agg(
        count("*").alias("num_transfers")
    )
)

gold_df.show(truncate=False)

gold_df.write.mode("overwrite").parquet(
    "/app/data/gold/transfer_activity"
)