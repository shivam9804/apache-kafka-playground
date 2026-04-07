from confluent_kafka import SerializingProducer
from confluent_kafka.serialization import StringSerializer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

schema_registry_conf = {"url": "http://localhost:8081"}
schema_registry_client = SchemaRegistryClient(schema_registry_conf)

value_schema_str = """
{
  "type": "record",
  "name": "OrderEvent",
  "fields": [
    {"name": "user_id", "type": "int"},
    {"name": "event", "type": "string"}
  ]
}
"""

def delivery_report(err, msg):
    if err is not None:
        print("Delivery failed:", err)
    else:
        print(f"Delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

avro_serializer = AvroSerializer(
    schema_registry_client,
    value_schema_str
)

producer = SerializingProducer({
    "bootstrap.servers": "localhost:9092",
    "key.serializer": StringSerializer("utf_8"),
    "value.serializer": avro_serializer
})

data = {
    "user_id": "sever",
    "event": "login"
}

producer.produce(
    topic="orders_avro",
    key=str(data["user_id"]),
    value=data,
    on_delivery=delivery_report
)

producer.flush()
