# Data Sync: Kafka + Schema Registry Playground

This repo captures my hands‑on notes while wiring up a local Kafka stack, producing Avro‑encoded events, and consuming them back as JSON for debugging.

## What I set up
- **Single-node Kafka (KRaft)** via `docker-compose.yml` on ports `9092` (host) and `29092` (internal).
- **Confluent Schema Registry** on `8081` so the producer can register and validate Avro schemas.
- **Python tooling** (`confluent-kafka`, `fastavro`) pinned in `requirements.txt`.

## How to run it yourself
1) Start infra  
```bash
docker compose up -d
```

2) Produce an Avro message (registers the schema on first run)  
```bash
python producers/serialized-producer.py
```

3) Consume the messages as JSON for quick inspection  
```bash
python consumers/consumer.py
```

Stop the stack with `docker compose down` when finished.

## Code flow (quick tour)
- **producers/serialized-producer.py**  
  - Builds an Avro schema `OrderEvent` with fields `user_id:int` and `event:string`.  
  - Configures `SchemaRegistryClient` -> `AvroSerializer` -> `SerializingProducer`.  
  - Produces to topic `orders_avro`, key = `user_id`, value = dict, then flushes and logs delivery info.

- **consumers/consumer.py**  
  - Subscribes to topic `orders` (can change to `orders_avro` to read Avro payloads).  
  - Polls, decodes UTF‑8, attempts `json.loads`, and prints structured output; falls back with a skip notice on decode errors.

## Notes & gotchas I hit
- Kafka advertised listeners are set so both host (`localhost:9092`) and internal Docker (`kafka:29092`) clients work.
- If you change the topic name, update it in both producer and consumer.
- For new schemas, adjust `value_schema_str` and the `data` dict to keep them in sync; Schema Registry will version them.
- `consumer.group.id` is `my_group_debug_123` so offsets are isolated—use a new id to replay from the beginning.

## Next ideas
- Add a consumer that deserializes Avro directly using Schema Registry.  
