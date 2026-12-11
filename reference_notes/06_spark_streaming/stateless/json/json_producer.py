import json
import pandas as pd
from confluent_kafka import Producer

# Kafka Configuration
conf = {
    'bootstrap.servers': 'localhost:9092',  # Update with your Kafka broker(s)
    'client.id': 'pandas-json-producer'
}

# Create Kafka Producer
producer = Producer(conf)

# Callback function to check delivery status
def delivery_report(err, msg):
    if err is not None:
        print(f'Error: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

# Kafka topic name
topic = "json_topic"

# Sample DataFrame
df = pd.DataFrame([
    {"customer_id": 101, "name": "Alice", "age": 25, "credit_score": 720},
    {"customer_id": 102, "name": "Bob", "age": 30, "credit_score": 680},
    {"customer_id": 103, "name": "Charlie", "age": 40, "credit_score": 800}
])

# Loop through DataFrame and produce each row as a JSON message
for _, row in df.iterrows():
    message = row.to_dict()  # Convert row to dictionary
    producer.produce(
        topic,
        key=str(message["customer_id"]),  # Using customer_id as key
        value=json.dumps(message),  # Convert dict to JSON string
        callback=delivery_report
    )

# Ensure all messages are sent
producer.flush()

print("All messages produced successfully!")
