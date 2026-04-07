import json
from confluent_kafka import Consumer

consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'my_group_debug_123',
    'auto.offset.reset': 'earliest'
})

consumer.subscribe(['orders'])

print("Waiting for messages...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        raw_value = msg.value().decode('utf-8')

        try:
            data = json.loads(raw_value)
            print(f"Received JSON message: {data}")
        except json.JSONDecodeError:
            print(f"Skipping non-JSON message: {raw_value}")


except KeyboardInterrupt:
    print("Stopping consumer...")
finally:
    consumer.close()