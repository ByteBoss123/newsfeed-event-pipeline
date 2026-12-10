package feedpipe.kafka;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.TreeMap;

/**
 * Reads a bounded snapshot of a Kafka topic as text lines: at open it records each partition's
 * high watermark, then fetches every partition from its start offset up to that watermark,
 * round-robin, so the job sees records in broker arrival order per partition.
 *
 * Offsets are tracked by this class (manual assignment). The end offsets double as the run's
 * checkpoint: the job publishes them in its manifest, and a rerun over the same offsets is skipped.
 */
public final class KafkaLineSource implements Iterator<String>, AutoCloseable {
    private final KafkaFetcher client;
    private final String topic;
    private final Map<Integer, Long> next = new TreeMap<>();
    private final Map<Integer, Long> end = new TreeMap<>();
    private final Map<Integer, Long> perPartition = new TreeMap<>();
    private final ArrayDeque<String> buffer = new ArrayDeque<>();
    private final int fetchBytes;
    private long records, fetchCalls, batches;
    private int cursor;

    public KafkaLineSource(String hostPort, String topic, int fetchBytes) throws IOException {
        String[] hp = hostPort.split(":");
        this.client = new KafkaFetcher(hp[0], Integer.parseInt(hp[1]), "feedpipe");
        this.topic = topic;
        this.fetchBytes = fetchBytes;
        short[] fetch = client.apiVersions(KafkaFetcher.API_FETCH);
        if (fetch == null || fetch[0] > 4 || fetch[1] < 4) throw new IOException("broker does not support Fetch v4");
        List<Integer> parts = client.partitions(topic);
        if (parts.isEmpty()) throw new IOException("topic not found: " + topic);
        for (int p : parts) {
            next.put(p, 0L);
            // a zero-byte style probe: fetch from 0 just to learn the high watermark
            KafkaFetcher.FetchResult r = client.fetch(topic, p, 0, 1);
            end.put(p, r.highWatermark());
            perPartition.put(p, 0L);
        }
    }

    /** Partition -> end offset (exclusive) of the snapshot being read. */
    public Map<Integer, Long> endOffsets() {
        return end;
    }

    @Override
    public boolean hasNext() {
        while (buffer.isEmpty()) {
            if (done()) return false;
            fill();
        }
        return true;
    }

    @Override
    public String next() {
        if (!hasNext()) throw new NoSuchElementException();
        return buffer.poll();
    }

    private boolean done() {
        for (var e : next.entrySet()) if (e.getValue() < end.get(e.getKey())) return false;
        return true;
    }

    private void fill() {
        Integer[] parts = next.keySet().toArray(new Integer[0]);
        for (int i = 0; i < parts.length; i++) {
            int p = parts[(cursor + i) % parts.length];
            long off = next.get(p);
            if (off >= end.get(p)) continue;
            cursor = (cursor + i + 1) % parts.length;
            try {
                KafkaFetcher.FetchResult r = client.fetch(topic, p, off, fetchBytes);
                fetchCalls++;
                batches += r.batches();
                long upTo = end.get(p);
                long last = off - 1;
                for (KafkaFetcher.Record rec : r.records()) {
                    if (rec.offset() >= upTo) break;
                    if (rec.offset() != last + 1) throw new IOException("offset gap on partition " + p + ": " + last + " -> " + rec.offset());
                    last = rec.offset();
                    buffer.add(new String(rec.value(), StandardCharsets.UTF_8));
                    records++;
                    perPartition.merge(p, 1L, Long::sum);
                }
                if (last < off) throw new IOException("no progress on partition " + p + " at offset " + off);
                next.put(p, last + 1);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return;
        }
    }

    public Map<String, Object> stats() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("topic", topic);
        m.put("partitions", end.size());
        m.put("records_consumed", records);
        m.put("records_per_partition", perPartition.toString());
        m.put("end_offsets", end.toString());
        long lag = 0;
        for (var e : end.entrySet()) lag += e.getValue() - next.get(e.getKey());
        m.put("final_lag", lag);
        m.put("fetch_requests", fetchCalls);
        m.put("record_batches_crc32c_verified", client.batchesCrcVerified());
        return m;
    }

    @Override
    public void close() throws IOException {
        client.close();
    }
}
