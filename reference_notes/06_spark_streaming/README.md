## Docker
- Run 00_spark_compose
- Open 2 terminal first for spark container second for kafka
### Browser:
- Open RustFS UI http://127.0.0.1:9001
- User: `dataops`
- Password: `Ankara06`
- Create a bucket: `datasets`

# 1. STATELESS 
## 1.2. File source (text) stateless transformations example
- In this example we will use RustFS object storage as file source and spark streaming console as sink. Inside kafka container the data-generator will generate iris data to RustFS.

### Terminal-local: 
- Create virtual env and install data-generator requirements.txt
```bash
cd week9
git clone https://github.com/erkansirin78/data-generator.git
cd data-generator

uv init .

uv add -r requirements.txt

source .venv/bin/activate
```
### Terminal-local
- start stream data
```commandline
python dataframe_to_s3.py -eu http://localhost:9000 -buc datasets \
-k /iris_stream_text_input/iris  \
-aki dataops -sac Ankara06 -b 0.5 -z 10 -r 5
```

### Terminal-spark:
- start app
```
cd /opt/examples/stateless

spark-submit --packages org.apache.hadoop:hadoop-aws:3.4.2 file_source_text_stateless.py
```
 

## 1.2 File source (csv) stateless transformations example
- In this example we will use MinIO object storage as file source and spark streaming console as sink. Inside kafka container the data-generator will generate iris data to MinIO. Batch dataframe will infer schema, therefore we will generate data to MinIO to another location than the streaming source.

### Terminal-local: 
- Schema preparation
```
# For batch dataframe schema creation
cd /data-generator/

 python dataframe_to_s3.py \
-eu http://minio:9000 -buc datasets \
-k /iris_schema/iris  -aki dataops -sac Ankara06 -oh True 
```

### Terminal-local:
- start stream data
```commandline
python dataframe_to_s3.py -eu http://minio:9000 -buc datasets \
-k /iris_stream_input/iris  \
-aki dataops -sac Ankara06 -b 0.5 -z 10 -r 5
```
### Terminal-spark: 
- start app
```
cd /opt/examples/stateless

spark-submit --packages org.apache.hadoop:hadoop-aws:3.4.2 file_source_csv_stateless.py
```

# 2. STATEFUL

## 2.1. Socket source wordcount
### Terminal-local
- Install and start netcat
```commandline
sed -i 's|http://deb.debian.org/debian|http://archive.debian.org/debian|g' /etc/apt/sources.list
sed -i 's|http://security.debian.org/debian-security|http://archive.debian.org/debian-security|g' /etc/apt/sources.list

apt update
apt install netcat-openbsd
nc -lk 9999
```

### Terminal-spark:
- start app
```
cd /opt/examples/stateful
spark-submit \
--packages org.apache.hadoop:hadoop-aws:3.4.2 \
wordcount_from_socket.py
```

### Terminal-local:
- start typing some words 
```
hello spark
whatsup spark
spark streaming
. . .
```

```
Ctrl+C for Terminal-kafka and Terminal-spark
```


## 2.2. Windowed aggregation 
### Terminal-kafka:
```commandline
python dataframe_to_s3.py -eu http://minio:9000 -buc datasets \
-k /iris_stream_input/iris  \
-aki dataops -sac Ankara06 -b 0.5 -z 10 -r 5 -shf True
```

### Terminal-spark
- start app / or pycharm run
```
spark-submit \
--packages org.apache.hadoop:hadoop-aws:3.4.2 \
windowed_aggregations.py
```


- After a little while, expected output
```
-------------------------------------------
Batch: 7
-------------------------------------------
+------------------------------------------+---------------+-----+
|window                                    |Species        |count|
+------------------------------------------+---------------+-----+
|[2021-06-20 03:48:00, 2021-06-20 03:49:00]|Iris-versicolor|3    |
|[2021-06-20 03:48:00, 2021-06-20 03:49:00]|Iris-setosa    |50   |
|[2021-06-20 03:48:30, 2021-06-20 03:49:30]|Iris-virginica |13   |
|[2021-06-20 03:48:30, 2021-06-20 03:49:30]|Iris-setosa    |50   |
|[2021-06-20 03:48:30, 2021-06-20 03:49:30]|Iris-versicolor|50   |
|[2021-06-20 03:49:00, 2021-06-20 03:50:00]|Iris-versicolor|47   |
|[2021-06-20 03:49:00, 2021-06-20 03:50:00]|Iris-virginica |50   |
|[2021-06-20 03:49:00, 2021-06-20 03:50:00]|Iris-setosa    |23   |
|[2021-06-20 03:49:30, 2021-06-20 03:50:30]|Iris-versicolor|32   |
|[2021-06-20 03:49:30, 2021-06-20 03:50:30]|Iris-virginica |37   |
+------------------------------------------+---------------+-----+
only showing top 10 rows
``` 

# 3. Recovering from Failures with Exactly-Once Guarantees

### Terminal-kafka: 
```commandline
python dataframe_to_s3.py -eu http://minio:9000 -buc datasets \
-k /iris_stream_input/iris  \
-aki dataops -sac Ankara06 -b 1.0 -z 4 -r 5 -idx True
```

### Terminal-spark:
```commandline
spark-submit \
--packages org.apache.hadoop:hadoop-aws:3.4.2 \
from_file_exactly_once.py
```

- After a while stop app from Terminal-1 wait and restart


```
Batch: 4
-------------------------------------------
+---------------------------------------------------------+
|value                                                    |
+---------------------------------------------------------+
|16,5.4,3.9,1.3,0.4,Iris-setosa,2020-08-26 11:33:14.868206|
|17,5.1,3.5,1.4,0.3,Iris-setosa,2020-08-26 11:33:15.869574|
|18,5.7,3.8,1.7,0.3,Iris-setosa,2020-08-26 11:33:16.875260|
|19,5.1,3.8,1.5,0.3,Iris-setosa,2020-08-26 11:33:17.877819|
+---------------------------------------------------------+
^CTraceback (most recent call last):
  File "/home/train/venvspark/dev/06_spark_streaming/exactly-once/from_file_exactly_once.py", line 29, in <module>
    streamingQuery.awaitTermination()
  File "/opt/manual/spark/python/pyspark/sql/streaming.py", line 103, in awaitTermination
    return self._jsq.awaitTermination()
  File "/opt/manual/spark/python/lib/py4j-0.10.9-src.zip/py4j/java_gateway.py", line 1303, in __call__
  File "/opt/manual/spark/python/lib/py4j-0.10.9-src.zip/py4j/java_gateway.py", line 1033, in send_command
  File "/opt/manual/spark/python/lib/py4j-0.10.9-src.zip/py4j/java_gateway.py", line 1200, in send_command
  File "/usr/lib64/python3.6/socket.py", line 586, in readinto
    return self._sock.recv_into(b)
  File "/opt/manual/spark/python/pyspark/context.py", line 274, in signal_handler
    raise KeyboardInterrupt()
KeyboardInterrupt
```


- Restart app again / or pycharm run
```
spark-submit \
--packages org.apache.hadoop:hadoop-aws:3.4.2 \
from_file_exactly_once.py
```

- Tekrar çalışınca kaldığı yerden devam edecektir.
```
Batch: 5
-------------------------------------------
+---------------------------------------------------------+
|value                                                    |
+---------------------------------------------------------+
|20,5.4,3.4,1.7,0.2,Iris-setosa,2020-08-26 11:33:18.894882|
|21,5.1,3.7,1.5,0.4,Iris-setosa,2020-08-26 11:33:19.903369|
|22,4.6,3.6,1.0,0.2,Iris-setosa,2020-08-26 11:33:20.907816|
|23,5.1,3.3,1.7,0.5,Iris-setosa,2020-08-26 11:33:21.911178|
+---------------------------------------------------------+

-------------------------------------------
Batch: 6
-------------------------------------------
+---------------------------------------------------------+
|value                                                    |
+---------------------------------------------------------+
|24,4.8,3.4,1.9,0.2,Iris-setosa,2020-08-26 11:33:22.926390|
|25,5.0,3.0,1.6,0.2,Iris-setosa,2020-08-26 11:33:23.928104|
|26,5.0,3.4,1.6,0.4,Iris-setosa,2020-08-26 11:33:24.929621|
|27,5.2,3.5,1.5,0.2,Iris-setosa,2020-08-26 11:33:25.931520|
+---------------------------------------------------------+

-------------------------------------------
```




# 4. Read From Kafka
- Architecture
data-generator -> kafka <- spark -> spark console output (terminal)

### Terminal-kafka: 
- Is test1 topic exist?

```bash
docker exec -it kafka \
 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic test1 --partitions 3 \
--replication-factor 1
```

### Terminal-spark:
- Start spark app 
```bash
spark-submit --master local --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,org.apache.hadoop:hadoop-aws:3.4.2,org.postgresql:postgresql:42.7.10 read_from_kafka.py
```


- Wait until spark streaming app starts to see 
```
Batch: 0
-------------------------------------------
+---+-----+-----+---------+------+---------+
|key|value|topic|partition|offset|timestamp|
+---+-----+-----+---------+------+---------+
+---+-----+-----+---------+------+---------+
```

### Terminal-kafka:
- Start data_generator to produce iris data to test1 topic
```
python3 dataframe_to_kafka.py -b kafka:9092 -t test1 -shf True
```

- Expected output
```commandline
Batch: 2
-------------------------------------------
+---+-------------------------------+-----+---------+------+-----------------------+
|key|value                          |topic|partition|offset|timestamp              |
+---+-------------------------------+-----+---------+------+-----------------------+
|82 |5.8,2.7,3.9,1.2,Iris-versicolor|test1|0        |55    |2024-11-04 02:57:27.245|
|1  |4.9,3.0,1.4,0.2,Iris-setosa    |test1|0        |56    |2024-11-04 02:57:28.26 |
|56 |6.3,3.3,4.7,1.6,Iris-versicolor|test1|0        |57    |2024-11-04 02:57:29.807|
|107|7.3,2.9,6.3,1.8,Iris-virginica |test1|0        |58    |2024-11-04 02:57:30.314|
|90 |5.5,2.6,4.4,1.2,Iris-versicolor|test1|2        |41    |2024-11-04 02:57:26.191|
|50 |7.0,3.2,4.7,1.4,Iris-versicolor|test1|2        |42    |2024-11-04 02:57:26.702|
|130|7.4,2.8,6.1,1.9,Iris-virginica |test1|2        |43    |2024-11-04 02:57:30.827|
|81 |5.5,2.4,3.7,1.0,Iris-versicolor|test1|1        |39    |2024-11-04 02:57:27.753|
|113|5.7,2.5,5.0,2.0,Iris-virginica |test1|1        |40    |2024-11-04 02:57:28.787|
|19 |5.1,3.8,1.5,0.3,Iris-setosa    |test1|1        |41    |2024-11-04 02:57:29.294|
|13 |4.3,3.0,1.1,0.1,Iris-setosa    |test1|1        |42    |2024-11-04 02:57:31.338|
|20 |5.4,3.4,1.7,0.2,Iris-setosa    |test1|1        |43    |2024-11-04 02:57:31.859|
+---+-------------------------------+-----+---------+------+-----------------------+
```

# 5. Write to Kafka 

data generator (test1) -> kafka  <- spark -> kafka(test2) <- kafka-console-consumer.sh (test2)

### Terminal-kafka-1:
- Create kafka topic 
```
/kafka/bin/kafka-topics.sh \
--bootstrap-server localhost:9092 \
--create --topic test2 \
replication-factor 1 \
--partitions 3 \
--config max.message.bytes=64000 \
--config flush.messages=1 \
--config retention.bytes=100000000 \
--config retention.ms=604800
```
- Max 95 mb delete after 10 mins 

- Produce message with data-generator to test1 topic  
```commandline
python3 dataframe_to_kafka.py -b kafka:9092 -t test1 -shf True
```


### Terminal-spark:
```
spark-submit \
--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,org.apache.hadoop:hadoop-aws:3.4.2 \
write_to_kafka.py
```

### Terminal-kafka-2:
- Console consumer ile test2 topiğini consume et 
```
/kafka/bin/kafka-console-consumer.sh \
--bootstrap-server localhost:9092 \
--topic test2
```


# Delta --> Write and Read Delta
==============================

### Terminal-1: Start data-generator
- ` rm -rf /tmp/stream_output/* `
- generate logs
```
python dataframe_to_log.py \
-i /data-generator/orders.csv \
-o /tmp/stream_output/
-idx False
```

### Terminal-2: Start streaming (inside vm)
```
spark-submit --master local \
--packages io.delta:delta-spark_2.13:4.3.1 \
--conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
delta/write_and_read_delta.py
```
- It will take some time

# Foreach batch

data generator -> minio <- spark -> [postgresql, minio (parquet)]

```commandline
create database traindb;
create user train with encrypted password 'Ankara06';
grant all privileges on database traindb to train;
\c traindb
grant all privileges on schema public to train;
```

### Terminal-kafka: Start data-generator
```commandline
python3 dataframe_to_s3.py -eu http://minio:9000 -buc datasets \
-k /iris_stream_input/iris  \
-aki dataops -sac Ankara06 -b 1.0 -z 4 -r 5
```

### Terminal-spark: Start streaming
```
spark-submit --master local \
--packages org.apache.hadoop:hadoop-aws:3.4.2,org.postgresql:postgresql:42.7.3 \
from_csv_to_multiple_sink_forach_batch.py
```






# Delta --> upsert records
====================================
- VM 6144 MB, yarn 4500 MB

- Case: We will use some part of customers table as base table then we will stream full datasets of customers some of them already in delta table and some of them new. New records will be inserted while existing ones updated. Some city is changed in full datasets like Çorum Istanbul Ankara


### Terminal-1: Start data-generator
- Download dataset
```
wget -P ~/datasets https://raw.githubusercontent.com/erkansirin78/datasets/master/deltalake_streaming_demo/customers_full.csv

wget -P ~/datasets/ https://raw.githubusercontent.com/erkansirin78/datasets/master/deltalake_streaming_demo/customers_train.csv
```

- Generate customers_train data for delta table base to read batch and write
```
python dataframe_to_log.py \
-i ~/datasets/deltalake_streaming_demo/customers_train.csv \
-z 100 -b 0.05
```

- copy output to 07_spark_streaming/deltalake/customers_delta_base_table

- Clean delta table directory
` hdfs dfs -rm -R -skipTrash /user/train/delta-stream-customers/* ` 

- Run from PyCharm `batch_read_delta.py` to form base delta table

- Clean checkpointdir
` hdfs dfs -rm -R -skipTrash /user/train/delta-customers-upsert-checkpoint `  

- Clean output
` rm -rf ~/data-generator/output/* `  


- Generate customers_full dataset
```
python dataframe_to_log.py \
-i ~/datasets/deltalake_streaming_demo/customers_train.csv \
-z 150
```

### Terminal-2 Start streaming
- Start streaming
```
spark-submit --master yarn \
--packages io.delta:delta-spark_2.13:4.3.1 \
upsert_delta.py
```

- When data-generator is over stop streaming

- From PyCharm run batch_read_delta.py
- see table count it must be 1000.
