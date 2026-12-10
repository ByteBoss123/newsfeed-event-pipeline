"""Publish MIND-small impression rows to a Kafka topic, keyed by user id.

Each line of behaviors.tsv becomes one message (value = the raw TSV row, key = user id), so all of a
user's impressions land in the same partition and keep their relative order. Messages are sent in
file order, which is impression-id order, not event-time order: the consumer has to handle that.

Usage: python3 scripts/produce_impressions.py data/raw/behaviors.tsv localhost:9092 impressions 4
Writes produce stats to results/kafka_produce.json.
"""
import json
import sys
import time

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

path, bootstrap, topic, partitions = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])

admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="feedpipe-admin")
if topic not in admin.list_topics():
    admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
admin.close()

producer = KafkaProducer(
    bootstrap_servers=bootstrap,
    acks="all",
    compression_type=None,       # the Java consumer reads uncompressed record batches
    linger_ms=20,
    batch_size=256 * 1024,
    max_request_size=4 * 1024 * 1024,
)

sent = 0
failed = []
t0 = time.time()
with open(path, encoding="utf-8") as f:
    for line in f:
        line = line.rstrip("\n")
        user = line.split("\t", 2)[1]
        fut = producer.send(topic, key=user.encode(), value=line.encode())
        fut.add_errback(lambda e: failed.append(repr(e)))
        sent += 1
producer.flush()
secs = time.time() - t0
producer.close()

stats = {
    "topic": topic,
    "partitions": partitions,
    "messages_sent": sent,
    "send_failures": len(failed),
    "produce_seconds": round(secs, 2),
    "messages_per_sec": round(sent / secs),
    "acks": "all",
    "key": "user_id",
}
json.dump(stats, open("results/kafka_produce.json", "w"), indent=2)
print(json.dumps(stats, indent=2))
if failed:
    sys.exit(1)
