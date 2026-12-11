from pyspark.sql import SparkSession, functions as F

accessKeyId='dataops'
secretAccessKey='Ankara06'
bucket_name = "datasets"
stream_source_text_directory = "/iris_stream_input"
stream_sink_directory = "/iris_stream_output"

# spark session
spark = (SparkSession.builder
         .appName("File Source CSV Stateless")
        .config("spark.hadoop.fs.s3a.access.key", accessKeyId)
        .config("spark.hadoop.fs.s3a.secret.key", secretAccessKey)
        .config("spark.hadoop.fs.s3a.path.style.access", True)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .getOrCreate())

# set log level
spark.sparkContext.setLogLevel('ERROR')

# source schema
iris_schema = "SepalLengthCm float, SepalWidthCm float, PetalLengthCm float, PetalWidthCm float, " \
              "Species string, time timestamp "

# read data from csv schema
lines = (spark
         .readStream.format("csv")
         .schema(iris_schema)
         .option("header", False)
         .load(f"s3a://{bucket_name}{stream_source_text_directory}"))


windowedCounts = lines.groupBy(
    F.window(F.col("time"), "1 minutes"),
    F.col("Species")
).count().orderBy("window")



checkpointDir = f"s3a://{bucket_name}/checkpoint/windowed_agg1"

streamingQuery = (windowedCounts
                  .writeStream
                  .format("console")
                  .outputMode("complete")
                  .trigger(processingTime="5 second")
                  .option("checkpointLocation", checkpointDir)
                  .option("numRows", 30)
                  .option("truncate", False)
                  .start())


streamingQuery.awaitTermination()