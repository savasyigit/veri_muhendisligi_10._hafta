from pyspark.sql import SparkSession, functions as F

accessKeyId='dataops'
secretAccessKey='Ankara06'
bucket_name = "datasets"
stream_source_text_directory = "/iris_stream_input"
stream_sink_directory = "/iris_stream_output"

spark = (SparkSession.builder
         .appName("Exactly Once")
         .config("spark.hadoop.fs.s3a.access.key", accessKeyId)
         .config("spark.hadoop.fs.s3a.secret.key", secretAccessKey)
         .config("spark.hadoop.fs.s3a.path.style.access", True)
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .getOrCreate())

spark.sparkContext.setLogLevel('ERROR')


lines = (spark
.readStream.format("text")
.option("maxFilesPerTrigger", 1)
         .load(f"s3a://{bucket_name}{stream_source_text_directory}"))



checkpointDir = f"s3a://{bucket_name}/checkpoint/exactly_once_guarantee"

streamingQuery = (lines
.writeStream
.format("console")
.outputMode("append")
.trigger(processingTime="1 second")
.option("checkpointLocation", checkpointDir)
.option("numRows",4)
.option("truncate",False)
.start())



streamingQuery.awaitTermination()