package feedpipe.sink;

import feedpipe.model.Event;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;

/**
 * Writes events as Hive-style partitions (date=YYYY-MM-DD/hour=HH/part-0.csv.gz).
 * Output goes to a staging directory first; a _MANIFEST.tsv with per-file row counts and SHA-256
 * plus the input fingerprint is written last, then the staging directory is atomically renamed
 * into place. A rerun whose input fingerprint matches the published manifest is skipped, so the
 * job is idempotent and readers never see a half-written table.
 */
public final class PartitionedWriter implements AutoCloseable {
    public static final String HEADER = "impression_id,user_id,event_ts,news_id,position,clicked,category";

    private final Path target;
    private final Path staging;
    private final String inputFingerprint;
    private final Map<String, BufferedWriter> open = new HashMap<>();
    private final Map<String, Long> rows = new TreeMap<>();

    public PartitionedWriter(Path target, String inputFingerprint) throws IOException {
        this.target = target;
        this.inputFingerprint = inputFingerprint;
        this.staging = target.resolveSibling(target.getFileName() + "._staging");
        deleteTree(staging);
        Files.createDirectories(staging);
    }

    /** True when the target already holds output for exactly this input. */
    public static boolean upToDate(Path target, String inputFingerprint) throws IOException {
        Path m = target.resolve("_MANIFEST.tsv");
        if (!Files.exists(m)) return false;
        String first = Files.readAllLines(m).get(0);
        return first.equals("input_sha256\t" + inputFingerprint);
    }

    public void write(Event e, String category) throws IOException {
        ZonedDateTime t = Instant.ofEpochSecond(e.tsEpochSec()).atZone(ZoneOffset.UTC);
        String part = String.format("date=%04d-%02d-%02d/hour=%02d", t.getYear(), t.getMonthValue(), t.getDayOfMonth(), t.getHour());
        BufferedWriter w = open.get(part);
        if (w == null) {
            Path dir = Files.createDirectories(staging.resolve(part));
            w = new BufferedWriter(new OutputStreamWriter(
                    new GZIPOutputStream(Files.newOutputStream(dir.resolve("part-0.csv.gz")), 1 << 16), StandardCharsets.UTF_8));
            w.write(HEADER);
            w.newLine();
            open.put(part, w);
        }
        w.write(e.impressionId() + "," + e.userId() + "," + e.tsEpochSec() + "," + e.newsId() + ","
                + e.position() + "," + (e.clicked() ? 1 : 0) + "," + category);
        w.newLine();
        rows.merge(part, 1L, Long::sum);
    }

    /** Closes files, writes the manifest, and publishes atomically. Returns total rows. */
    public long commit() throws IOException {
        for (BufferedWriter w : open.values()) w.close();
        open.clear();
        StringBuilder sb = new StringBuilder();
        sb.append("input_sha256\t").append(inputFingerprint).append('\n');
        sb.append("partition\trows\tsha256\n");
        long total = 0;
        for (var e : rows.entrySet()) {
            Path f = staging.resolve(e.getKey()).resolve("part-0.csv.gz");
            sb.append(e.getKey()).append('\t').append(e.getValue()).append('\t').append(sha256(f)).append('\n');
            total += e.getValue();
        }
        Files.writeString(staging.resolve("_MANIFEST.tsv"), sb.toString());
        Path old = target.resolveSibling(target.getFileName() + "._old");
        deleteTree(old);
        if (Files.exists(target)) Files.move(target, old, StandardCopyOption.ATOMIC_MOVE);
        Files.move(staging, target, StandardCopyOption.ATOMIC_MOVE);
        deleteTree(old);
        return total;
    }

    public int partitions() {
        return rows.size();
    }

    @Override
    public void close() throws IOException {
        for (BufferedWriter w : open.values()) w.close();
    }

    public static String sha256(Path f) throws IOException {
        try (InputStream in = Files.newInputStream(f)) {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] buf = new byte[1 << 16];
            int n;
            while ((n = in.read(buf)) > 0) md.update(buf, 0, n);
            return HexFormat.of().formatHex(md.digest());
        } catch (java.security.NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    static void deleteTree(Path p) throws IOException {
        if (!Files.exists(p)) return;
        try (Stream<Path> s = Files.walk(p)) {
            for (Path x : s.sorted(Comparator.reverseOrder()).toList()) Files.delete(x);
        }
    }
}
