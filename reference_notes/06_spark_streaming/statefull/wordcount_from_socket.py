from pyspark.sql import SparkSession, functions as F


# SparkSession
spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel('ERROR')


# Read Data
lines = (spark
.readStream.format("socket")
.option("host", "kafka")
.option("port", 9999)
.load())


# # Transformation
words = lines.select( F.explode(F.split(F.col("value"), "\\s+")).alias("word"))
counts = words.groupBy("word").count().orderBy(F.desc("count"))



checkpointDir = "file:///tmp/streaming/wordcount_from_socket"
# Write results
streamingQuery = (counts
.writeStream
.format("console")
.outputMode("complete")
.trigger(processingTime="4 second")
.option("checkpointLocation", checkpointDir)
.start())

streamingQuery.awaitTermination()
