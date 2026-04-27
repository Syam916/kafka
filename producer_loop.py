import json
import uuid
import time
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092"
})

def delivery_report(err, msg):
    if err:
        print(f"[ERROR] Delivery failed: {err}")
    else:
        print(f"[OK] Delivered to {msg.topic()} partition {msg.partition()} offset {msg.offset()}")

for i in range(1, 21):
    order = {
        "order_id": str(uuid.uuid4()),
        "user": f"user_{i}",
        "item": "frozen yogurt",
        "quantity": i
    }

    producer.produce(
        topic="orders",
        value=json.dumps(order).encode("utf-8"),
        callback=delivery_report
    )

    producer.poll(0)
    time.sleep(1)

producer.flush()