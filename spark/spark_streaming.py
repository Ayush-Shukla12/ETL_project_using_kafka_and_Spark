 # spark/spark_streaming.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, regexp_replace
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

schema = StructType([
    StructField("name", StringType()),
    StructField("symbol", StringType()),
    StructField("price", StringType()),
    StructField("market_cap", StringType()),
    StructField("volume", StringType()),
    StructField("timestamp", DoubleType())
])

spark = SparkSession.builder \
    .appName("CryptoStreamingETL") \
    .getOrCreate()

df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crypto_topic") \
    .option("startingOffsets", "latest") \
    .load()

json_df = df.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")).select("data.*")

clean_df = json_df \
    .withColumn("price_num", regexp_replace(col("price"), "[$,]", "").cast("double")) \
    .withColumn("market_cap_num", regexp_replace(col("market_cap"), "[$,]", "").cast("double")) \
    .withColumn("volume_num", regexp_replace(col("volume"), "[$,]", "").cast("double"))

# write to postgres
jdbc_url = "jdbc:postgresql://localhost:5432/cryptodb"
properties = {
    "user": "postgres",
    "password": "password",
    "driver": "org.postgresql.Driver"
}

# Because foreachBatch + write.jdbc works reliably in streaming:
def foreach_batch_function(df, epoch_id):
    df.write.jdbc(url=jdbc_url, table="crypto_prices", mode="append", properties=properties)

query = clean_df.writeStream \
    .foreachBatch(foreach_batch_function) \
    .outputMode("update") \
    .option("checkpointLocation", "checkpoints/crypto_etl_ckpt") \
    .start()

query.awaitTermination()
