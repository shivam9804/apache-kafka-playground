import json
import random
from confluent_kafka import Producer

user_id = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
events = ["login", "logout", "purchase", "view"]

def delivery_report(err, msg):
    if err is not None:
        print("Delivery failed:", err)
    else:
        print(f"Delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

producer = Producer({
    'bootstrap.servers': 'localhost:9092',
    'enable.idempotence': True,
    # 'transactional.id': 'my_transactional_id_123'
    'acks': 'all',
    # 'retries': 5,
    'linger.ms': 5,
    'compression.type': 'snappy',
    # 'delivery.timeout.ms': 30000
})

for _ in range(20):

    data = {
        "user_id": user_id[random.randint(0, 9)],
        "event": events[random.randint(0, 3)],
    }

    producer.produce(
        'orders',
        key=str(data['user_id']),
        value=json.dumps(data).encode('utf-8'),
        callback=delivery_report
    )

producer.flush()
print("Message produced successfully.")