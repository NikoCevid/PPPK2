import json
from kafka import KafkaConsumer, TopicPartition
from pymongo import MongoClient, ASCENDING

# ======================
# CONFIG
# ======================

KAFKA_BROKER = "localhost:9092"
TOPIC = "observations"

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "birds"

# ======================
# SAFE JSON DESERIALIZER
# ======================

def safe_json_deserializer(value):
    try:
        if value is None:
            return None

        text = value.decode("utf-8").strip()
        if not text:
            return None

        return json.loads(text)
    except json.JSONDecodeError:
        return None

# ======================
# MONGO CONNECT
# ======================

client = MongoClient(MONGO_URI)
db = client[DB_NAME]
observations = db["observations"]

# indeksi (korisno kasnije)
observations.create_index("taxonCode")
observations.create_index([("location.lat", ASCENDING), ("location.lon", ASCENDING)])

# ======================
# KAFKA CONSUMER
# ======================

consumer = KafkaConsumer(
    bootstrap_servers=KAFKA_BROKER,
    enable_auto_commit=False,          # snapshot read
    auto_offset_reset="earliest",
    value_deserializer=safe_json_deserializer,
    consumer_timeout_ms=2000
)

# dohvat particija
partitions = consumer.partitions_for_topic(TOPIC)
if not partitions:
    print("❌ Topic 'observations' not found or has no partitions.")
    exit(0)

topic_partitions = [TopicPartition(TOPIC, p) for p in sorted(partitions)]
consumer.assign(topic_partitions)

# ======================
# SNAPSHOT END OFFSETS
# ======================

end_offsets = consumer.end_offsets(topic_partitions)

# kreni od početka
for tp in topic_partitions:
    consumer.seek_to_beginning(tp)

print("📥 Reading observations from Kafka (snapshot mode)...")

done_partitions = set()
inserted = 0

# ======================
# CONSUME LOOP
# ======================

while len(done_partitions) < len(topic_partitions):
    records = consumer.poll(timeout_ms=1000)

    for tp, messages in records.items():
        for msg in messages:

            # ako smo prešli snapshot granicu
            if msg.offset >= end_offsets[tp]:
                done_partitions.add(tp)
                continue

            payload = msg.value
            if payload is None:
                continue

            # normalizacija različitih izvora
            taxon_code = (
                payload.get("taxonCode")
                or payload.get("speciesCode")
                or payload.get("taxon_id")
            )

            location = payload.get("location") or {
                "lat": payload.get("lat"),
                "lon": payload.get("lon")
            }

            document = {
                "taxonCode": taxon_code,
                "location": {
                    "lat": location.get("lat"),
                    "lon": location.get("lon")
                },
                "observedAt": payload.get("observedAt") or payload.get("timestamp"),
                "source": payload.get("source", "unknown"),
                "raw": payload,
                "kafka": {
                    "topic": TOPIC,
                    "partition": tp.partition,
                    "offset": msg.offset
                }
            }

            observations.insert_one(document)
            inserted += 1

        # provjera je li ova particija gotova
        if consumer.position(tp) >= end_offsets[tp]:
            done_partitions.add(tp)

print(f"✅ Done. Inserted {inserted} observations.")


from pathlib import Path
BASE_DIR = Path(__file__).resolve().parent.parent
(BASE_DIR / "logs").mkdir(exist_ok=True)
(BASE_DIR / "logs/02_kafka.done").write_text("done")
