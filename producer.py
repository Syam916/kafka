import json
import uuid

from confluent_kafka import Producer

producer_config = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(producer_config)

def delivery_report(err, msg):
    if err:
        print(f"[ERROR] Delivery failed: {err}")
    else:
        print(f"[OK] Delivered {msg.value().decode('utf-8')}")
        print(f"[OK] Delivered to {msg.topic()} : partition {msg.partition()} : at offset {msg.offset()}")

order = {
    "order_id": str(uuid.uuid4()),
    "user": "lara",
    "user_email": "lara@example.com",
    "item": "frozen yogurt",
    "quantity": 10
}

# Produce to orders topic
producer.produce(
    topic="orders",
    value=json.dumps(order).encode("utf-8"),
    callback=delivery_report
)

# Produce to email_notifications topic for the email service
email_message = {
    "to": order["user_email"],
    "subject": "Order Confirmation",
    "body": f"Hi {order['user']}, your order for {order['quantity']}x {order['item']} has been placed!"
}

producer.produce(
    topic="email_notifications",
    value=json.dumps(email_message).encode("utf-8"),
    callback=delivery_report
)

producer.flush()