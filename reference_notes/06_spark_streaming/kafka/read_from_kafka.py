from pyspark.sql import SparkSession, functions as F

accessKeyId='dataops'
secretAccessKey='Ankara06'
bucket_name = "datasets"
checkpoint_directory = "/checkpoint/kafka_read"

spark = (SparkSession.builder
        .appName("Read From Kafka")
        .config("spark.hadoop.fs.s3a.access.key", accessKeyId)
        .config("spark.hadoop.fs.s3a.secret.key", secretAccessKey)
        .config("spark.hadoop.fs.s3a.path.style.access", True)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
.getOrCreate())

spark.sparkContext.setLogLevel('ERROR')


# Read data from kafka source
lines = (spark
.readStream
.format("kafka")
.option("kafka.bootstrap.servers", "kafka:9092")
.option("subscribe", "test1")
.load())


# deserialize key and value
lines2 = lines.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)",
                          "topic", "partition", "offset", "timestamp")


# lines3 = lines2.withColumn("value2", F.split(F.col("value"), ",")) \
#                 .withColumn("Species", F.trim(F.split(F.col("value"), ",")[4])) \
#                 .withColumn("SepalLengthCm", F.split(F.col("value"), ",")[0]) \
#                 .filter(F.col("Species") == "Iris-setosa")


checkpointDir = f"s3a://{bucket_name}{checkpoint_directory}"
# write result to console sink
streamingQuery = (lines2
.writeStream
.format("console")
.outputMode("append")
.trigger(processingTime="2 second")
.option("checkpointLocation", checkpointDir)
.option("numRows",20)
.option("truncate",False)
.start())


# start streaming
streamingQuery.awaitTermination()