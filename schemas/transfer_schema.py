from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)

transfer_schema = StructType([
    StructField("player", StringType(), True),
    StructField("from_club", StringType(), True),
    StructField("to_club", StringType(), True),
    StructField("fee_million_eur", IntegerType(), True)
])