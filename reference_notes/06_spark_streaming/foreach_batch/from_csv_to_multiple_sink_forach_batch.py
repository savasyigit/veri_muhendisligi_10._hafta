from pyspark.sql import SparkSession, functions as F

accessKeyId='dataops'
secretAccessKey='Ankara06'
bucket_name = "datasets"
stream_source_text_directory = "/iris_stream_input"
checkpoint_directory = "/checkpoint/foreachbatch"
stream_sink_directory = "/iris_stream_output"


spark = (SparkSession.builder.appName("File Source to Multiple Sinks")
        .config("spark.hadoop.fs.s3a.access.key", accessKeyId)
        .config("spark.hadoop.fs.s3a.secret.key", secretAccessKey)
        .config("spark.hadoop.fs.s3a.path.style.access", True)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .getOrCreate())

spark.sparkContext.setLogLevel('ERROR')

iris_schema = "SepalLengthCm float, SepalWidthCm float, PetalLengthCm float, PetalWidthCm float, " \
              "Species string, time timestamp"

# Postgresql connection string
jdbcUrl = "jdbc:postgresql://postgresql:5432/traindb?user=train&password=Ankara06"

# Read from source
lines = (spark
         .readStream.format("csv")
         .schema(iris_schema)
         .option("header", False)
         .load(f"s3a://{bucket_name}{stream_source_text_directory}"))

# Streaming transformations

def write_to_multiple_sinks(df, batchId):
    df.persist()
    df.show()

    # write postgresql
    df.write.jdbc(url=jdbcUrl,
                  table="iris_stream",
                  mode="append",
                  properties={"driver": 'org.postgresql.Driver'})

    # write to file
    df.write \
        .format("parquet") \
        .mode("append") \
        .save(f"s3a://{bucket_name}{stream_sink_directory}")

    df.unpersist()

# Sink
checkpointDir = f"s3a://{bucket_name}/checkpoint/foreachbatch"
# start streaming
streamingQuery = (lines
                  .writeStream
                  .foreachBatch(write_to_multiple_sinks)
                  .option("checkpointLocation", checkpointDir)
                  .start())

#
streamingQuery.awaitTermination()
