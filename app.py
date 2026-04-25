from flask import Flask, jsonify, send_file
from kafka import KafkaConsumer
import json
import threading
from collections import deque, Counter

app = Flask(__name__)

# 🔥 Store ONLY recent data (for real trending)
recent_orders = deque(maxlen=50)
latest_data = {}

def consume_data():
    global recent_orders, latest_data

    consumer = KafkaConsumer(
        'restaurant_orders',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='latest',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

    print("Consumer started...")

    for message in consumer:
        data = message.value

        # 🔥 Print EXACT Kafka data
        print("Received:", data)

        restaurant = data.get("restaurant", "")

        # store latest message
        latest_data = data

        # store only recent restaurants
        recent_orders.append(restaurant)


# Run consumer in background
threading.Thread(target=consume_data, daemon=True).start()


@app.route('/data')
def get_data():
    # 🔥 Count only recent orders
    counts = Counter(recent_orders)

    # sort top restaurants
    sorted_restaurants = sorted(
        counts.items(),
        key=lambda x: x[1],
        reverse=True
    )[:6]

    result = []
    for name, count in sorted_restaurants:
        result.append({
            "name": name,
            "orders": count
        })

    return jsonify({
        "latest": latest_data,   # latest Kafka message
        "top": result            # real-time trending
    })


@app.route('/')
def home():
    return send_file("index.html")


if __name__ == "__main__":
    app.run(debug=True)