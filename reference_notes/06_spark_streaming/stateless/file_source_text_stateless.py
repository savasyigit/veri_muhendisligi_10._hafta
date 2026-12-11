from pyspark.sql import SparkSession, functions as F

accessKeyId='dataops'
secretAccessKey='Ankara06'
bucket_name = "datasets"
stream_source_text_directory = "/iris_stream_text_input"
stream_sink_directory = "/iris_stream_output"

spark = (SparkSession.builder
        .appName("File Source Text Stateless")
        .config("spark.hadoop.fs.s3a.access.key", accessKeyId)
        .config("spark.hadoop.fs.s3a.secret.key", secretAccessKey)
        .config("spark.hadoop.fs.s3a.path.style.access", True)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", "http://rustfs:9000")
         .getOrCreate())

spark.sparkContext.setLogLevel('ERROR')


lines = (spark
.readStream.format("text")
#.option("cleanSource", "DELETE")
.load(f"s3a://{bucket_name}{stream_source_text_directory}"))


# Operation
lines2 = lines.withColumn("SepalLengthCm", F.split(F.col("value"), ",")[0]) \
        .withColumn("SepalWidthCm", F.split(F.col("value"), ",")[1]) \
        .withColumn("PetalLengthCm", F.split(F.col("value"), ",")[2]) \
        .withColumn("PetalWidthCm", F.split(F.col("value"), ",")[3]) \
        .withColumn("Species", F.split(F.col("value"), ",")[4]) \
        .withColumn("Year", F.year(F.split(F.col("value"), ",")[5])) \
        .drop("value")






checkpointDir = f"s3a://{bucket_name}/checkpoint/file_source_text_stateless"

# streamingQuery = (lines2
# .writeStream
# .format("console")
# .outputMode("append")
# .trigger(processingTime="5 second")
# .option("numRows",4)
# .option("truncate",False)
# .option("checkpointLocation", checkpointDir)
# .start())

streamingQuery = (lines2
.writeStream
.format("csv")
.outputMode("append")
.trigger(processingTime="5 second")
.option("checkpointLocation", checkpointDir)
.start(f"s3a://{bucket_name}/{stream_sink_directory}/irisout_"))


#.option("checkpointLocation", checkpointDir)
streamingQuery.awaitTermination()
