import json

from confluent_kafka import Consumer

consumer_config = {
    "bootstrap.servers": "localhost:9092",
    # "group.id": "order-tracker",
    "group.id": "email-service",
    "auto.offset.reset": "earliest"
}

consumer = Consumer(consumer_config)

consumer.subscribe(["email_notifications"])

print("📧 Email Service is running and subscribed to email_notifications topic")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("❌ Error:", msg.error())
            continue

        value = msg.value().decode("utf-8")
        email_data = json.loads(value)
        print(f"\n--- SENDING EMAIL ---")
        print(f"To: {email_data['to']}")
        print(f"Subject: {email_data['subject']}")
        print(f"Body: {email_data['body']}")
        print(f"----------------------\n")
except KeyboardInterrupt:
    print("\n🔴 Stopping email service")

finally:
    consumer.close()