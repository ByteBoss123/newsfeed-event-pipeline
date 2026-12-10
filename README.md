# News Feed Event Pipeline (Java + Kafka)

An event pipeline for news-feed impression logs that can read from a file or from a Kafka topic. It is written in plain Java 17 with no third-party libraries: the probabilistic data structures, the external merge sort and the indexed heap are all implemented from scratch. It processes the real **MIND-small** Microsoft News click logs, which hold 5,843,444 article exposures from 50,000 users. Each sketch is scored against an exact answer computed from the same data, and the published table is checked with SQL in DuckDB.

## What it does

```
behaviors.tsv ──▶ Kafka topic `impressions` (4 partitions, keyed by user)
                         │  Java consumer (Kafka wire protocol, CRC-32C checked)
                         ▼
                  validate/parse ─┬─▶ quarantine.tsv (bad rows + reason)
news.tsv ─▶ article catalog      │
                                 ▼ explode impressions -> slot-level events
                 ┌───────────────┼───────────────────────────┬───────────────────────┐
                 ▼               ▼                           ▼                       ▼
   Hive-partitioned table   sketches vs exact          external sort            external sort
   date=/hour=/part-0.csv.gz  HyperLogLog (users)      by (user, time)          by event time
   staging + manifest +       Count-Min + heap (top-K)        ▼                       ▼
   atomic rename (idempotent) Bloom filter (dedup)     30-min sessionizer      hourly CTR windows
                 ▼                                                              (watermark)
   sql/dq_checks.sql (DuckDB): 10 checks, incl. SQL hourly CTR == Java windows
```

| Component | File | Notes |
|---|---|---|
| Kafka producer | `scripts/produce_impressions.py` | kafka-python, `acks=all`, keyed by user id so each user's impressions stay ordered in one partition |
| Kafka consumer | `kafka/KafkaFetcher.java`, `kafka/KafkaLineSource.java` | JDK-only implementation of ApiVersions, Metadata and Fetch v4; decodes v2 record batches and verifies each batch's CRC-32C; reads a bounded snapshot up to each partition's high watermark |
| Row contract + quarantine | `ingest/BehaviorParser.java` | 8 rejection reasons; rows referencing an unknown article are quarantined |
| HyperLogLog | `sketch/HyperLogLog.java` | p=14, linear-counting small-range correction, mergeable |
| Count-Min Sketch | `sketch/CountMinSketch.java` | ε/δ sizing, optional conservative update |
| Streaming top-K | `sketch/HeavyHitters.java` + `IndexedMinHeap.java` | CMS estimates and a size-K indexed min-heap with O(log K) key updates |
| Bloom filter | `sketch/BloomFilter.java` | m, k sized from n and target FPP; double hashing |
| External merge sort | `sort/ExternalSorter.java` | 500K-event sorted runs spilled to disk, k-way merge with a priority queue |
| Event-time windows | `stream/WindowedCtr.java` | tumbling hourly windows, watermark = max event time minus allowed lateness |
| Sessionization | `session/Sessionizer.java` | 30-minute inactivity gap; rejects unsorted input |
| Partitioned sink | `sink/PartitionedWriter.java` | gzip CSV, per-file SHA-256 manifest, atomic publish, skips reruns on unchanged input |

## Data

MIND-small training split (Wu et al., ACL 2020), from Microsoft News. The official Azure download URL was unreachable from the build machine, so the files came from a public GitHub mirror that had split the training set 90/10. After joining the two parts back together, the data matches the official MIND-small training statistics: 156,965 impressions with IDs contiguous from 1 to 156,965, 50,000 users, 51,282 articles and 5,843,444 slot-level events. Timestamps have no time zone in the source, so they are stored as given and labelled UTC.

## Results (measured, `out/report.json`)

**Ingest.** All 156,965 rows passed validation, so zero rows were quarantined. 3,238 impressions come from users with no click history (cold start), which the contract allows. The run published 5,843,444 rows into 144 hourly partitions (37 MB gzip). Overall CTR is 4.045%.

**HyperLogLog (16 KB per sketch).**
- Distinct users: estimated 50,277 against an exact 50,000, a +0.55% error. The theoretical standard error is 0.81%.
- Daily distinct users: every day is within 0.79% of exact.
- Distinct clickers per category: mean absolute error 0.47%, max 0.99%, across 16 categories.
- Merging the six daily sketches gives exactly the same estimate as the single global sketch.

**Count-Min Sketch + heap top-20 most-clicked articles (297 KB sketch, 7,713 distinct clicked articles).**
- Recall@20 against the exact top-20 is 1.0.
- Counts for the top 20 are exact.
- Across all articles, the mean over-count is 0.055 clicks and the max is 10 clicks.
- It never under-counted, which the run asserts.

**Bloom filter vs `HashSet<Long>` for repeat (user, article) exposures.** 14.6% of the 5.84M exposures repeat a pair seen earlier, leaving 4,988,584 unique pairs.

| | Memory | Time | Error |
|---|---|---|---|
| Exact `HashSet<Long>` | ~436 MB (measured heap delta) | 7.0–8.6 s | exact |
| Bloom, target FPP 1% | 6.0 MB (1.4% of HashSet) | 0.57 s | measured FPP 0.98% on 1M absent pairs; 8,421 first-seen pairs wrongly flagged as repeats |
| Bloom, target FPP 0.1% | 9.0 MB (2.1%) | 0.79 s | measured FPP 0.098%; 638 wrongly flagged |

**Late data.** The export is stored in impression-ID order, not event-time order: 156,951 of 156,965 rows arrive with an older timestamp than an earlier row. A streaming job that consumed the export in file order would drop most events as late:

| Allowed lateness | 0 | 5 min | 1 h | 6 h | 24 h |
|---|---|---|---|---|---|
| Events dropped as late | 99.86% | 99.86% | 99.67% | 97.66% | 78.92% |

The fix used here is a bounded-memory external sort by event time (12 spilled runs) followed by windowing with zero lateness. That drops 0 events, emits all 144 hourly windows, and matches the batch count exactly. Sort plus windowing took 1.1 s.

**Sessions (30-minute gap).**
- The 5.84M events were merged from 12 sorted runs into 146,403 sessions.
- MIND-small samples impressions per user and keeps only impressions with at least one click, so 93.7% of sessions contain a single impression. For the 9,183 sessions with more than one impression, median length is 826 s and p90 is 1,671 s.

**Throughput.** A full pass takes 19.9 s (about 294K events/s) on a 2-vCPU machine. That pass includes the exact baselines, two external sorts and writing gzip partitions. A rerun on unchanged input skips republishing and takes 5.0 s.

**Data-quality checks (DuckDB).** All 10 pass:
- row and partition counts match the manifest
- no null keys
- the click label is binary
- (impression, slot) is unique
- slots are contiguous within each impression
- each row's partition matches its event timestamp
- every slot in an impression carries the same user and timestamp
- the hourly CTR computed in SQL matches the Java windows exactly
- every partition file's SHA-256 matches the manifest

As a negative test, deleting one row from one partition made 5 of the 10 checks fail.

## Kafka ingestion (measured, `results/report_kafka.json`)

The impressions were published to a Kafka topic and the Java pipeline consumed them from the broker instead of the file.

- **Broker:** Tansu 0.6.0, an open-source broker that implements the Apache Kafka protocol, built from source with in-memory storage. The Apache Kafka download and Docker were not available on the build machine.
- **Producer:** 156,965 messages to topic `impressions` (4 partitions, keyed by user id, `acks=all`) in 14.0 s, with 0 send failures (`results/kafka_produce.json`).
- **Consumer:** the official Java client could not be downloaded, so `kafka/KafkaFetcher.java` speaks the protocol directly. It consumed all 156,965 messages in 86 Fetch requests, verified the CRC-32C of all 832 record batches, checked that offsets had no gaps, and finished with a lag of 0. Consuming and processing everything took 42 s.
- **Exactly once:** the table built from Kafka matches the table built from the file row for row: 5,843,444 rows on both sides, 5,843,444 distinct (impression, slot) keys, and 0 rows on either side missing from the other. The hourly CTR and top-20 outputs are byte-identical (`results/kafka_vs_file_check.txt`). All 10 DuckDB checks pass on the Kafka output (`results/dq_checks_kafka.txt`).
- **Idempotent reruns:** the run's input identity is the topic's end offsets. A second run over the same offsets consumed the topic again but skipped republishing (`results/kafka_rerun_check.json`).
- **Arrival order:** consuming from Kafka keeps the late-data problem. Even with 24 hours of allowed lateness, 78.9% of events would be dropped, so the event-time re-sort stays necessary.

Offsets are assigned manually and tracked by the job, not committed through a consumer group.

## Run

```bash
./build.sh            # javac (--release 17, -Xlint:all -Werror) + 15 tests + jar
./build.sh run        # also runs the pipeline: data/raw -> out/
pip install duckdb && python3 scripts/run_dq.py

# Kafka path (broker on localhost:9092)
pip install kafka-python
python3 scripts/produce_impressions.py data/raw/behaviors.tsv localhost:9092 impressions 4
java -Xmx4g -jar build/feedpipe.jar data/raw out_kafka kafka://localhost:9092/impressions
python3 scripts/run_dq.py out_kafka
```

Place `behaviors.tsv` and `news.tsv` from MIND-small train in `data/raw/`. The tests use a small runner of their own (`src/test/java/feedpipe/Tests.java`) because JUnit could not be fetched from Maven Central on the build machine.

## Limits

- Everything runs on a single node with a single broker. The sketches and the sort are the building blocks a distributed job would use (mergeable HLL, per-partition sorted runs), but nothing here runs on Spark or Flink.
- The Kafka consumer supports uncompressed record batches and manual partition assignment only; it does not join consumer groups or commit offsets to the broker.
- Arrival order (file order, or Kafka partition order) stands in for real ingestion order. MIND does not record when an event was ingested.
- HashSet memory is a measured JVM heap delta after GC, so it is approximate.
