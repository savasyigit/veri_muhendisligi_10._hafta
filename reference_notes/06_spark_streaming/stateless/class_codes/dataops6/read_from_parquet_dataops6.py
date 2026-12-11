from pyspark.sql import SparkSession, functions as F


spark = (SparkSession.builder
         .appName("Streaming Example")
         .getOrCreate()
         )

spark.sparkContext.setLogLevel('ERROR')
## Create schema
"""
mkdir schema_infer
python dataframe_to_log.py -o schema_infer/ -ofp True
"""
df = (spark.read
             .parquet("file:///home/train/data-generator/schema_infer"))

iris_schema = df.schema
# print(iris_schema)

## Read stream data
stream_df = (spark.readStream
            .schema(iris_schema)
            .option("cleanSource", "delete")
             .parquet("file:///home/train/data-generator/output"))


## Operation
# df_versicolors = stream_df.filter("Species == 'Iris-versicolor' AND SepalWidthCm > 2.7")

checkpointDir = "file:///tmp/streaming/file_source_csv_stateless"

## Sink
streamingQuery = (stream_df
                  .writeStream
                  .format("console")
                  .outputMode("append")
                  .trigger(processingTime="5 second")
                  .option("numRows", 10)
                  .option("truncate", False)
                  .option("checkpointLocation", checkpointDir)
                  .start())

streamingQuery.awaitTermination()

