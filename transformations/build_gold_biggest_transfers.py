# transformations/build_gold_biggest_transfers.py

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("GoldBiggestTransfers")
    .getOrCreate()
)

df = spark.read.parquet(
    "/app/data/silver/transfers"
)

gold_df = (
    df.orderBy(
        df.fee_million_eur.desc()
    )
)

gold_df.show()

gold_df.write.mode("overwrite").parquet(
    "/app/data/gold/biggest_transfers"
)