package feedpipe;

import feedpipe.ingest.BehaviorParser;
import feedpipe.ingest.NewsCatalog;
import feedpipe.model.Event;
import feedpipe.model.Impression;
import feedpipe.session.Sessionizer;
import feedpipe.sink.PartitionedWriter;
import feedpipe.sketch.BloomFilter;
import feedpipe.sketch.CountMinSketch;
import feedpipe.sketch.HeavyHitters;
import feedpipe.sketch.HyperLogLog;
import feedpipe.sketch.IndexedMinHeap;
import feedpipe.sort.ExternalSorter;
import feedpipe.stream.WindowedCtr;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;

/**
 * Dependency-free test suite (Maven Central was unreachable from the build machine, so no JUnit).
 * Every public static void method named test* runs; a thrown exception fails it.
 */
public final class Tests {

    public static void main(String[] args) throws Exception {
        int pass = 0, fail = 0;
        for (Method m : Tests.class.getDeclaredMethods()) {
            if (!m.getName().startsWith("test")) continue;
            try {
                m.invoke(null);
                pass++;
                System.out.println("PASS " + m.getName());
            } catch (java.lang.reflect.InvocationTargetException e) {
                fail++;
                System.out.println("FAIL " + m.getName() + ": " + e.getCause());
            }
        }
        System.out.println(pass + " passed, " + fail + " failed");
        if (fail > 0) System.exit(1);
    }

    static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    // ---------------- parser ----------------

    static NewsCatalog catalog() throws Exception {
        Path f = Files.createTempFile("news", ".tsv");
        Files.writeString(f, "N1\tsports\tgolf\tt\ta\tu\t[]\t[]\nN2\tnews\tus\tt\ta\tu\t[]\t[]\n");
        return NewsCatalog.load(f);
    }

    public static void testParserAcceptsValidRow() throws Exception {
        BehaviorParser p = new BehaviorParser(catalog());
        Impression i = p.parse("7\tU42\t11/11/2019 9:05:58 AM\tN1 N2\tN1-1 N2-0");
        check(i != null, "valid row rejected: " + p.lastError());
        check(i.slots() == 2 && i.clicked()[0] && !i.clicked()[1], "slots/clicks wrong");
        check(i.historyLength() == 2, "history length");
    }

    public static void testParserAllowsEmptyHistory() throws Exception {
        BehaviorParser p = new BehaviorParser(catalog());
        check(p.parse("7\tU42\t11/11/2019 9:05:58 PM\t\tN1-0") != null, "empty history should be valid");
    }

    public static void testParserQuarantineReasons() throws Exception {
        BehaviorParser p = new BehaviorParser(catalog());
        String[][] cases = {
                {"7\tU42\t11/11/2019 9:05:58 AM\tN1", "field_count=4"},
                {"x\tU42\t11/11/2019 9:05:58 AM\t\tN1-1", "bad_impression_id"},
                {"7\tX42\t11/11/2019 9:05:58 AM\t\tN1-1", "bad_user_id"},
                {"7\tU42\t2019-11-11 09:05\t\tN1-1", "bad_timestamp"},
                {"7\tU42\t11/11/2019 9:05:58 AM\tN1 bad\tN1-1", "bad_history_id"},
                {"7\tU42\t11/11/2019 9:05:58 AM\t\t", "no_slots"},
                {"7\tU42\t11/11/2019 9:05:58 AM\t\tN1-2", "bad_click_label"},
                {"7\tU42\t11/11/2019 9:05:58 AM\t\tN99-1", "unknown_news_id"},
        };
        for (String[] c : cases) {
            check(p.parse(c[0]) == null, "should reject: " + c[0]);
            check(p.lastError().equals(c[1]), "expected " + c[1] + " got " + p.lastError());
        }
    }

    // ---------------- sketches ----------------

    public static void testBloomHasNoFalseNegativesAndBoundedFpp() {
        BloomFilter bf = new BloomFilter(100_000, 0.01);
        for (long i = 0; i < 100_000; i++) bf.putIfAbsentReportSeen(i * 7919);
        for (long i = 0; i < 100_000; i++) check(bf.mightContain(i * 7919), "false negative");
        int fp = 0;
        for (long i = 0; i < 200_000; i++) if (bf.mightContain(-1 - i)) fp++;
        double rate = fp / 200_000.0;
        check(rate < 0.015, "fpp too high: " + rate);
    }

    public static void testHllWithinThreeSigma() {
        for (int n : new int[]{100, 10_000, 1_000_000}) {
            HyperLogLog h = new HyperLogLog(14);
            for (int i = 0; i < n; i++) h.add(i);
            double rel = Math.abs(h.estimate() - n) / n;
            check(rel < 3 * h.theoreticalStdError(), "n=" + n + " rel err " + rel);
        }
    }

    public static void testHllMergeEqualsUnion() {
        HyperLogLog a = new HyperLogLog(12), b = new HyperLogLog(12), all = new HyperLogLog(12);
        for (int i = 0; i < 50_000; i++) {
            (i % 2 == 0 ? a : b).add(i);
            all.add(i);
        }
        a.merge(b);
        check(a.estimate() == all.estimate(), "merge must equal single sketch over the union");
    }

    public static void testCmsNeverUndercountsAndRespectsBound() {
        double eps = 0.001;
        CountMinSketch cms = new CountMinSketch(eps, 0.01, false);
        Random r = new Random(1);
        Map<Long, Long> exact = new HashMap<>();
        for (int i = 0; i < 200_000; i++) {
            long k = (long) Math.floor(Math.pow(r.nextDouble(), 3) * 10_000); // skewed
            cms.add(k, 1);
            exact.merge(k, 1L, Long::sum);
        }
        long bound = (long) Math.ceil(eps * cms.totalCount());
        int over = 0;
        for (var e : exact.entrySet()) {
            long est = cms.estimate(e.getKey());
            check(est >= e.getValue(), "undercount");
            if (est - e.getValue() > bound) over++;
        }
        check(over <= exact.size() * 0.01 + 1, "too many keys beyond eps*N: " + over);
    }

    public static void testIndexedHeapMatchesPriorityQueue() {
        IndexedMinHeap h = new IndexedMinHeap(1000);
        Map<Long, Long> prio = new HashMap<>();
        Random r = new Random(3);
        for (long k = 0; k < 1000; k++) {
            long p = r.nextInt(10_000);
            h.insert(k, p);
            prio.put(k, p);
        }
        for (int i = 0; i < 5000; i++) {
            long k = r.nextInt(1000);
            long p = r.nextInt(10_000);
            h.update(k, p);
            prio.put(k, p);
        }
        PriorityQueue<Long> ref = new PriorityQueue<>(prio.values());
        while (h.size() > 0) {
            long expected = ref.poll();
            check(h.minPriority() == expected, "heap order broken");
            h.pollMin();
        }
    }

    public static void testHeavyHittersFindsDominantKeys() {
        HeavyHitters hh = new HeavyHitters(5, 0.001, 0.01);
        for (int rep = 0; rep < 1000; rep++) {
            for (long k = 1; k <= 5; k++) for (int j = 0; j < k * 3; j++) hh.add(k);
            for (long k = 100; k < 140; k++) hh.add(k + rep * 40L); // long tail
        }
        Set<Long> got = new HashSet<>();
        for (long[] e : hh.top()) got.add(e[0]);
        check(got.equals(Set.of(1L, 2L, 3L, 4L, 5L)), "wrong heavy hitters " + got);
    }

    // ---------------- sort / stream / session / sink ----------------

    public static void testExternalSortMatchesInMemorySort() throws Exception {
        Random r = new Random(9);
        List<Event> all = new ArrayList<>();
        Path tmp = Files.createTempDirectory("sort");
        try (ExternalSorter s = new ExternalSorter(tmp, 1000, Event::compareUserTime)) {
            for (int i = 0; i < 25_000; i++) {
                Event e = new Event(r.nextInt(5000), r.nextInt(300), 1_573_000_000L + r.nextInt(500_000), r.nextInt(9000), r.nextInt(50), r.nextBoolean());
                all.add(e);
                s.add(e);
            }
            all.sort(Event::compareUserTime);
            Iterator<Event> it = s.sorted();
            check(s.runCount() == 25, "expected 25 runs, got " + s.runCount());
            int i = 0;
            while (it.hasNext()) {
                Event got = it.next();
                check(Event.compareUserTime(got, all.get(i)) == 0, "mismatch at " + i);
                i++;
            }
            check(i == all.size(), "lost events");
        }
    }

    public static void testWatermarkDropsOnlyLateEvents() {
        WindowedCtr w = new WindowedCtr(3600, 600); // 1h windows, 10 min lateness
        w.accept(0, true);          // window 0
        w.accept(3600 + 700, false); // watermark = 4300-600 = 3700 -> window 0 closes
        w.accept(10, true);          // late for window 0
        w.accept(3601, false);       // window 3600 still open
        check(w.lateEvents() == 1, "late=" + w.lateEvents());
        var res = w.finish();
        check(res.get(0L)[0] == 1 && res.get(3600L)[0] == 2, "window counts wrong");
    }

    public static void testSessionizerGapRule() {
        List<Event> ev = List.of(
                new Event(1, 1, 0, 10, 0, false),
                new Event(2, 1, 600, 11, 0, true),
                new Event(3, 1, 600 + 1801, 12, 0, false), // > 30 min gap -> new session
                new Event(4, 2, 50, 13, 0, true));
        List<Sessionizer.Session> out = new ArrayList<>();
        new Sessionizer(1800).run(ev.iterator(), out::add);
        check(out.size() == 3, "sessions=" + out.size());
        check(out.get(0).impressions() == 2 && out.get(0).clicks() == 1 && out.get(0).durationSec() == 600, "session 1 wrong");
    }

    public static void testSessionizerRejectsUnsortedInput() {
        List<Event> ev = List.of(new Event(1, 2, 0, 1, 0, false), new Event(2, 1, 0, 1, 0, false));
        try {
            new Sessionizer(1800).run(ev.iterator(), s -> {});
            throw new AssertionError("should have thrown");
        } catch (IllegalStateException expected) {
            // ok
        }
    }

    public static void testWriterIsAtomicAndIdempotent() throws Exception {
        Path dir = Files.createTempDirectory("sink").resolve("events");
        check(!PartitionedWriter.upToDate(dir, "abc"), "nothing published yet");
        try (PartitionedWriter w = new PartitionedWriter(dir, "abc")) {
            w.write(new Event(1, 1, 1_573_462_800L, 5, 0, true), "news"); // 2019-11-11 09:00 UTC
            w.write(new Event(1, 1, 1_573_462_800L, 6, 1, false), "sports");
            check(w.commit() == 2, "row count");
        }
        check(Files.exists(dir.resolve("date=2019-11-11/hour=09/part-0.csv.gz")), "partition path");
        check(PartitionedWriter.upToDate(dir, "abc"), "same input must be up to date");
        check(!PartitionedWriter.upToDate(dir, "def"), "changed input must rerun");
        check(!Files.exists(dir.resolveSibling("events._staging")), "staging left behind");
    }

    // ---------------- kafka decoding ----------------

    public static void testKafkaZigZagVarints() {
        // zig-zag varint encodings from the Kafka protocol spec / protobuf: 0->00, -1->01, 1->02, 300->d8 04, -150->ab 02
        int[][] cases = {{0, 0x00}, {-1, 0x01}, {1, 0x02}};
        for (int[] c : cases) {
            int got = feedpipe.kafka.KafkaFetcher.readVarint(java.nio.ByteBuffer.wrap(new byte[]{(byte) c[1]}));
            check(got == c[0], "varint " + c[1] + " -> " + got);
        }
        check(feedpipe.kafka.KafkaFetcher.readVarint(java.nio.ByteBuffer.wrap(new byte[]{(byte) 0xd8, 0x04})) == 300, "300");
        check(feedpipe.kafka.KafkaFetcher.readVarint(java.nio.ByteBuffer.wrap(new byte[]{(byte) 0xab, 0x02})) == -150, "-150");
        long big = 1_573_462_800_000L;
        long zz = (big << 1) ^ (big >> 63);
        java.io.ByteArrayOutputStream o = new java.io.ByteArrayOutputStream();
        while ((zz & ~0x7FL) != 0) { o.write((int) ((zz & 0x7F) | 0x80)); zz >>>= 7; }
        o.write((int) zz);
        check(feedpipe.kafka.KafkaFetcher.readVarlong(java.nio.ByteBuffer.wrap(o.toByteArray())) == big, "varlong timestamp");
    }
}
