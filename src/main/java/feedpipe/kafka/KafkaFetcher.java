package feedpipe.kafka;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * Minimal Kafka consumer written against the Kafka wire protocol with the JDK only
 * (the official kafka-clients jar could not be downloaded on the build machine).
 *
 * Implements exactly what this pipeline needs:
 *   - ApiVersions (v0) to confirm the broker supports the Fetch and Metadata versions used
 *   - Metadata (v1) to discover a topic's partitions
 *   - Fetch (v4) to read record batches from an explicit offset, with the partition high watermark
 *   - RecordBatch (magic v2) decoding: varint-encoded records, CRC-32C verification, no compression
 *
 * Offsets are managed by the caller (manual assignment + checkpointing), not by a consumer group.
 */
public final class KafkaFetcher implements AutoCloseable {
    public static final short API_FETCH = 1;
    public static final short API_METADATA = 3;
    public static final short API_VERSIONS = 18;

    /** One decoded record. */
    public record Record(int partition, long offset, long timestamp, byte[] key, byte[] value) {}

    /** Result of one Fetch call for one partition. */
    public record FetchResult(List<Record> records, long highWatermark, long nextOffset, int batches) {}

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private final String clientId;
    private int correlationId;
    private long crcChecked;

    public KafkaFetcher(String host, int port, String clientId) throws IOException {
        this.socket = new Socket();
        socket.connect(new InetSocketAddress(host, port), 10_000);
        socket.setSoTimeout(30_000);
        this.in = new DataInputStream(new java.io.BufferedInputStream(socket.getInputStream(), 1 << 16));
        this.out = new DataOutputStream(new java.io.BufferedOutputStream(socket.getOutputStream(), 1 << 16));
        this.clientId = clientId;
    }

    public long batchesCrcVerified() {
        return crcChecked;
    }

    // ------------------------------------------------------------------ requests

    private ByteBuffer call(short apiKey, short apiVersion, byte[] body) throws IOException {
        int cid = ++correlationId;
        ByteArrayOutputStream hdr = new ByteArrayOutputStream();
        DataOutputStream h = new DataOutputStream(hdr);
        h.writeShort(apiKey);
        h.writeShort(apiVersion);
        h.writeInt(cid);
        writeString(h, clientId);
        byte[] header = hdr.toByteArray();
        out.writeInt(header.length + body.length);
        out.write(header);
        out.write(body);
        out.flush();
        int size = in.readInt();
        byte[] resp = new byte[size];
        in.readFully(resp);
        ByteBuffer b = ByteBuffer.wrap(resp);
        int got = b.getInt();
        if (got != cid) throw new IOException("correlation id mismatch: sent " + cid + " got " + got);
        return b;
    }

    /** Returns [minVersion, maxVersion] the broker supports for apiKey, or null if unsupported. */
    public short[] apiVersions(short apiKey) throws IOException {
        ByteBuffer b = call(API_VERSIONS, (short) 0, new byte[0]);
        short err = b.getShort();
        if (err != 0) throw new IOException("ApiVersions error " + err);
        int n = b.getInt();
        for (int i = 0; i < n; i++) {
            short key = b.getShort(), min = b.getShort(), max = b.getShort();
            if (key == apiKey) return new short[]{min, max};
        }
        return null;
    }

    /** Partition ids of a topic (Metadata v1). */
    public List<Integer> partitions(String topic) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        DataOutputStream d = new DataOutputStream(body);
        d.writeInt(1);
        writeString(d, topic);
        ByteBuffer b = call(API_METADATA, (short) 1, body.toByteArray());
        int brokers = b.getInt();
        for (int i = 0; i < brokers; i++) {
            b.getInt();
            readString(b);
            b.getInt();
            readNullableString(b);
        }
        b.getInt(); // controller id
        int topics = b.getInt();
        List<Integer> parts = new ArrayList<>();
        for (int t = 0; t < topics; t++) {
            short err = b.getShort();
            String name = readString(b);
            b.get(); // is_internal
            int np = b.getInt();
            for (int p = 0; p < np; p++) {
                short perr = b.getShort();
                int id = b.getInt();
                b.getInt(); // leader
                int nr = b.getInt();
                for (int r = 0; r < nr; r++) b.getInt();
                int ni = b.getInt();
                for (int r = 0; r < ni; r++) b.getInt();
                if (name.equals(topic) && perr == 0) parts.add(id);
            }
            if (name.equals(topic) && err != 0) throw new IOException("Metadata error " + err + " for " + topic);
        }
        parts.sort(null);
        return parts;
    }

    /** Fetch v4 from one partition starting at offset. */
    public FetchResult fetch(String topic, int partition, long offset, int maxBytes) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        DataOutputStream d = new DataOutputStream(body);
        d.writeInt(-1);        // replica_id
        d.writeInt(500);       // max_wait_ms
        d.writeInt(1);         // min_bytes
        d.writeInt(maxBytes);  // max_bytes
        d.writeByte(0);        // isolation_level: read_uncommitted
        d.writeInt(1);
        writeString(d, topic);
        d.writeInt(1);
        d.writeInt(partition);
        d.writeLong(offset);
        d.writeInt(maxBytes);  // partition_max_bytes
        ByteBuffer b = call(API_FETCH, (short) 4, body.toByteArray());

        b.getInt(); // throttle_time_ms
        int nt = b.getInt();
        List<Record> records = new ArrayList<>();
        long hw = -1, next = offset;
        int batches = 0;
        for (int t = 0; t < nt; t++) {
            readString(b);
            int np = b.getInt();
            for (int p = 0; p < np; p++) {
                int pid = b.getInt();
                short err = b.getShort();
                hw = b.getLong();
                b.getLong(); // last_stable_offset
                int na = b.getInt();
                for (int a = 0; a < na; a++) {
                    b.getLong();
                    b.getLong();
                }
                if (err != 0) throw new IOException("Fetch error " + err + " on partition " + pid);
                int len = b.getInt();
                if (len <= 0) continue;
                ByteBuffer recs = b.slice(b.position(), len);
                b.position(b.position() + len);
                while (recs.remaining() >= 12) {
                    int start = recs.position();
                    long baseOffset = recs.getLong();
                    int batchLength = recs.getInt();
                    if (recs.remaining() < batchLength) break; // partial batch at the end of the response
                    ByteBuffer batch = recs.slice(recs.position(), batchLength);
                    recs.position(start + 12 + batchLength);
                    batches++;
                    next = Math.max(next, decodeBatch(pid, baseOffset, batch, offset, records) + 1);
                }
            }
        }
        return new FetchResult(records, hw, next, batches);
    }

    /** Decodes a magic-2 record batch; returns the last offset in it. */
    private long decodeBatch(int partition, long baseOffset, ByteBuffer b, long minOffset, List<Record> sink) throws IOException {
        b.getInt(); // partition_leader_epoch
        byte magic = b.get();
        if (magic != 2) throw new IOException("unsupported record batch magic " + magic);
        int crc = b.getInt();
        CRC32C c = new CRC32C();
        ByteBuffer rest = b.slice(b.position(), b.remaining());
        c.update(rest);
        if ((int) c.getValue() != crc) throw new IOException("CRC-32C mismatch in batch at offset " + baseOffset);
        crcChecked++;
        short attributes = b.getShort();
        if ((attributes & 0x7) != 0) throw new IOException("compressed batches are not supported (codec " + (attributes & 0x7) + ")");
        int lastOffsetDelta = b.getInt();
        long firstTimestamp = b.getLong();
        b.getLong(); // max_timestamp
        b.getLong(); // producer_id
        b.getShort(); // producer_epoch
        b.getInt(); // base_sequence
        int count = b.getInt();
        for (int i = 0; i < count; i++) {
            readVarint(b); // record length
            b.get(); // attributes
            long tsDelta = readVarlong(b);
            int offDelta = readVarint(b);
            byte[] key = readVarBytes(b);
            byte[] value = readVarBytes(b);
            int headers = readVarint(b);
            for (int h = 0; h < headers; h++) {
                readVarBytes(b);
                readVarBytes(b);
            }
            long off = baseOffset + offDelta;
            if (off >= minOffset) sink.add(new Record(partition, off, firstTimestamp + tsDelta, key, value));
        }
        return baseOffset + lastOffsetDelta;
    }

    // ------------------------------------------------------------------ encoding helpers

    private static void writeString(DataOutputStream d, String s) throws IOException {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        d.writeShort(bytes.length);
        d.write(bytes);
    }

    private static String readString(ByteBuffer b) {
        short n = b.getShort();
        byte[] bytes = new byte[n];
        b.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static String readNullableString(ByteBuffer b) {
        short n = b.getShort();
        if (n < 0) return null;
        byte[] bytes = new byte[n];
        b.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    public static int readVarint(ByteBuffer b) {
        int raw = 0, shift = 0;
        while (true) {
            byte x = b.get();
            raw |= (x & 0x7f) << shift;
            if ((x & 0x80) == 0) break;
            shift += 7;
            if (shift > 28) throw new IllegalStateException("varint too long");
        }
        return (raw >>> 1) ^ -(raw & 1); // zig-zag decode
    }

    public static long readVarlong(ByteBuffer b) {
        long raw = 0;
        int shift = 0;
        while (true) {
            byte x = b.get();
            raw |= (long) (x & 0x7f) << shift;
            if ((x & 0x80) == 0) break;
            shift += 7;
            if (shift > 63) throw new IllegalStateException("varlong too long");
        }
        return (raw >>> 1) ^ -(raw & 1);
    }

    private static byte[] readVarBytes(ByteBuffer b) {
        int n = readVarint(b);
        if (n < 0) return null;
        byte[] out = new byte[n];
        b.get(out);
        return out;
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
