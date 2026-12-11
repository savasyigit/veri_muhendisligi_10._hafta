from pyspark.sql import SparkSession, functions as F

accessKeyId='dataops'
secretAccessKey='Ankara06'
bucket_name = "datasets"
stream_source_directory = "/iris_stream_input"
stream_sink_directory = "/iris_stream_output"
schema_source_directory = "/iris_schema"


spark = (SparkSession.builder
    .appName("File Source CSV Stateless")
    .config("spark.hadoop.fs.s3a.access.key", accessKeyId)
    .config("spark.hadoop.fs.s3a.secret.key", secretAccessKey)
    .config("spark.hadoop.fs.s3a.path.style.access", True)
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .getOrCreate())

spark.sparkContext.setLogLevel('ERROR')

df = (spark.read.format("csv")
    .option("inferSchema", True)
    .option("header", True)
    .option("timestampFormat", "yyyy-MM-dd hh:mm:ss.SSSSSS")
    .load(f"s3a://{bucket_name}{schema_source_directory}"))

df.printSchema()

iris_schema = df.schema

# Source
lines = (spark
         .readStream.format("csv")
         .schema(iris_schema)
         .option("header", False)
         .load(f"s3a://{bucket_name}{stream_source_directory}"))


# Do the operation


# Sink
checkpointDir = f"s3a://{bucket_name}/checkpoint/file_source_csv_stateless"

streamingQuery = (lines
                  .writeStream
                  .format("console")
                  .outputMode("append")
                  .trigger(processingTime="4 second")
                  .option("numRows", 4)
                  .option("truncate", False)
                  .option("checkpointLocation", checkpointDir)
                  .start())

streamingQuery.awaitTermination()