from pyspark.sql import SparkSession, functions as F

accessKeyId='dataops'
secretAccessKey='Ankara06'
bucket_name = "datasets"
checkpoint_directory = "/checkpoint/kafka_write"

spark = (SparkSession.builder
.appName("Write to Kafka")
 .config("spark.hadoop.fs.s3a.access.key", accessKeyId)
        .config("spark.hadoop.fs.s3a.secret.key", secretAccessKey)
        .config("spark.hadoop.fs.s3a.path.style.access", True)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
.getOrCreate())

spark.sparkContext.setLogLevel('ERROR')

lines = (spark
.readStream
.format("kafka")
.option("kafka.bootstrap.servers", "kafka:9092")
.option("subscribe", "test1")
.load())

# deseriale value and
lines2 = lines.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
#
lines3 = lines2.withColumn("value2", F.split(F.col("value"), ",")) \
                .withColumn("Species", F.trim(F.split(F.col("value"), ",")[4])) \
                .withColumn("SepalLengthCm", F.split(F.col("value"), ",")[0]) \
                .filter(F.col("Species") == "Iris-setosa") \
    .drop("value")





# Prepare to write kafka
lines4 = lines3.withColumn("value", F.concat(F.col("Species"), F.lit(","), F.col("SepalLengthCm"))) \
.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")



checkpointDir = f"s3a://{bucket_name}{checkpoint_directory}"

streamingQuery = (lines4
.writeStream
.format("kafka")
.option("kafka.bootstrap.servers", "kafka:9092")
.option("topic", "test2")
.outputMode("append")
.option("checkpointLocation", checkpointDir)
.start())



streamingQuery.awaitTermination()