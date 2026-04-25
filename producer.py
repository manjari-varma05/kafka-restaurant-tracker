from kafka import KafkaProducer
import pandas as pd
import json
import time

# Load dataset (generated file)
data = pd.read_csv("zomato.csv")

# Create Kafka producer
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Producer started...")

while True:
    row = data.sample(1).iloc[0]

    message = {
        "restaurant": str(row['name']),
        "rating": float(row['rate']),
        "cost": int(row['approx_cost(for two people)']),
        "location": str(row['location'])
    }

    print("Sending:", message)
    producer.send('restaurant_orders', message)

    time.sleep(2)