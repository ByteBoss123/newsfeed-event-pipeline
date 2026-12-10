package feedpipe;

import feedpipe.ingest.BehaviorParser;
import feedpipe.ingest.NewsCatalog;
import feedpipe.model.Event;
import feedpipe.model.Impression;
import feedpipe.session.Sessionizer;
import feedpipe.sink.PartitionedWriter;
import feedpipe.sketch.BloomFilter;
import feedpipe.sketch.HeavyHitters;
import feedpipe.sketch.HyperLogLog;
import feedpipe.sort.ExternalSorter;
import feedpipe.stream.WindowedCtr;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * End-to-end batch run over MIND-small impression logs:
 *  1. validate + parse rows (bad rows -> quarantine), explode impressions into slot-level events
 *  2. one pass feeds: partitioned writer, external sorter, windowed CTR, and the sketches
 *  3. sketches are scored against exact answers computed from the same data
 *  4. sorted events are sessionized
 * Usage: Main <raw_dir> <out_dir>
 */
public final class Main {
    private static final int TOP_K = 20;
    private static final long[] LATENESS_SEC = {0, 300, 3600, 6 * 3600, 24 * 3600};

    public static void main(String[] args) throws Exception {
        Path raw = Path.of(args.length > 0 ? args[0] : "data/raw");
        Path out = Path.of(args.length > 1 ? args[1] : "out");
        Files.createDirectories(out);
        Path behaviors = raw.resolve("behaviors.tsv");
        Path newsFile = raw.resolve("news.tsv");
        Path events = out.resolve("events");
        // optional third argument: kafka://host:port/topic -> read impressions from Kafka instead of the file
        String kafkaUri = args.length > 2 ? args[2] : null;
        feedpipe.kafka.KafkaLineSource kafka = null;

        Map<String, Object> report = new LinkedHashMap<>();
        String fingerprint;
        if (kafkaUri != null) {
            String rest = kafkaUri.substring("kafka://".length());
            kafka = new feedpipe.kafka.KafkaLineSource(rest.substring(0, rest.indexOf('/')), rest.substring(rest.indexOf('/') + 1), 1 << 20);
            report.put("source", kafkaUri);
            // the topic snapshot (end offsets) is the input identity: same offsets -> same input
            fingerprint = sha256Hex(PartitionedWriter.sha256(newsFile) + "|" + kafkaUri + "|" + kafka.endOffsets());
        } else {
            report.put("source", behaviors.toString());
            fingerprint = fingerprint(behaviors, newsFile);
        }
        report.put("input_sha256", fingerprint);
        boolean skipWrite = PartitionedWriter.upToDate(events, fingerprint);
        report.put("partition_write_skipped_idempotent", skipWrite);

        NewsCatalog catalog = NewsCatalog.load(newsFile);
        BehaviorParser parser = new BehaviorParser(catalog);

        // ---- streaming structures ------------------------------------------------------------
        HyperLogLog hllUsers = new HyperLogLog(14);
        Map<String, HyperLogLog> hllUsersByDay = new TreeMap<>();
        Map<String, HyperLogLog> hllClickersByCategory = new TreeMap<>();
        Set<Integer> exactUsers = new HashSet<>();
        Map<String, Set<Integer>> exactUsersByDay = new TreeMap<>();
        Map<String, Set<Integer>> exactClickersByCategory = new TreeMap<>();

        HeavyHitters trending = new HeavyHitters(TOP_K, 0.0005, 0.001);
        Map<Integer, Long> exactClicks = new HashMap<>();

        List<WindowedCtr> windows = new ArrayList<>();
        for (long l : LATENESS_SEC) windows.add(new WindowedCtr(3600, l));

        long[] exposureKeys = new long[6_000_000];
        int nKeys = 0;

        Map<String, Long> quarantine = new TreeMap<>();
        long rows = 0, impressions = 0, eventCount = 0, clicks = 0, outOfOrderRows = 0, emptyHistory = 0;
        long maxTsSoFar = Long.MIN_VALUE;

        ExternalSorter sorter = new ExternalSorter(out.resolve("_sort_tmp"), 500_000, Event::compareUserTime);
        ExternalSorter timeSorter = new ExternalSorter(out.resolve("_sort_tmp_time"), 500_000, Main::compareEventTime);
        PartitionedWriter writer = skipWrite ? null : new PartitionedWriter(events, fingerprint);

        long t0 = System.nanoTime();
        java.util.Iterator<String> lines = kafka != null ? kafka
                : Files.newBufferedReader(behaviors, StandardCharsets.UTF_8).lines().iterator();
        try (BufferedWriter q = Files.newBufferedWriter(out.resolve("quarantine.tsv"), StandardCharsets.UTF_8)) {
            q.write("reason\traw_row\n");
            String line;
            while (lines.hasNext()) {
                line = lines.next();
                rows++;
                Impression imp = parser.parse(line);
                if (imp == null) {
                    quarantine.merge(parser.lastError(), 1L, Long::sum);
                    q.write(parser.lastError() + "\t" + line.replace('\t', ' ') + "\n");
                    continue;
                }
                impressions++;
                if (imp.historyLength() == 0) emptyHistory++;
                if (imp.tsEpochSec() < maxTsSoFar) outOfOrderRows++;
                maxTsSoFar = Math.max(maxTsSoFar, imp.tsEpochSec());
                String day = day(imp.tsEpochSec());

                hllUsers.add(imp.userId());
                hllUsersByDay.computeIfAbsent(day, d -> new HyperLogLog(14)).add(imp.userId());
                exactUsers.add(imp.userId());
                exactUsersByDay.computeIfAbsent(day, d -> new HashSet<>()).add(imp.userId());

                for (int i = 0; i < imp.slots(); i++) {
                    Event e = new Event(imp.impressionId(), imp.userId(), imp.tsEpochSec(), imp.newsIds()[i], i, imp.clicked()[i]);
                    eventCount++;
                    if (nKeys == exposureKeys.length) exposureKeys = Arrays.copyOf(exposureKeys, nKeys * 2);
                    exposureKeys[nKeys++] = e.userNewsKey();
                    for (WindowedCtr w : windows) w.accept(e.tsEpochSec(), e.clicked());
                    sorter.add(e);
                    timeSorter.add(e);
                    String cat = catalog.categoryOf(e.newsId());
                    if (writer != null) writer.write(e, cat);
                    if (e.clicked()) {
                        clicks++;
                        trending.add(e.newsId());
                        exactClicks.merge(e.newsId(), 1L, Long::sum);
                        hllClickersByCategory.computeIfAbsent(cat, c -> new HyperLogLog(14)).add(e.userId());
                        exactClickersByCategory.computeIfAbsent(cat, c -> new HashSet<>()).add(e.userId());
                    }
                }
            }
        }
        long published = writer != null ? writer.commit() : -1;
        double ingestSec = (System.nanoTime() - t0) / 1e9;

        if (kafka != null) {
            Map<String, Object> ks = kafka.stats();
            ks.put("consume_and_process_seconds", round(ingestSec, 2));
            ks.put("records_per_sec", Math.round(((Number) ks.get("records_consumed")).longValue() / ingestSec));
            report.put("kafka", ks);
            kafka.close();
        }
        report.put("catalog_articles", catalog.size());
        report.put("catalog_malformed_rows", catalog.malformedRows());
        report.put("raw_rows", rows);
        report.put("valid_impressions", impressions);
        report.put("quarantined_rows", quarantine);
        report.put("impressions_with_empty_history", emptyHistory);
        report.put("rows_arriving_out_of_event_time_order", outOfOrderRows);
        report.put("events", eventCount);
        report.put("clicks", clicks);
        report.put("overall_ctr", round((double) clicks / eventCount, 5));
        report.put("published_rows", published);
        report.put("partitions", writer != null ? writer.partitions() : -1);
        report.put("single_pass_seconds", round(ingestSec, 2));
        report.put("single_pass_events_per_sec", Math.round(eventCount / ingestSec));

        // ---- HyperLogLog vs exact ------------------------------------------------------------
        Map<String, Object> hll = new LinkedHashMap<>();
        hll.put("precision_p", 14);
        hll.put("sketch_bytes", hllUsers.sizeBytes());
        hll.put("theoretical_std_error", round(hllUsers.theoreticalStdError(), 5));
        hll.put("distinct_users", cmp(exactUsers.size(), hllUsers.estimate()));
        Map<String, Object> byDay = new LinkedHashMap<>();
        HyperLogLog merged = new HyperLogLog(14);
        for (var d : hllUsersByDay.entrySet()) {
            byDay.put(d.getKey(), cmp(exactUsersByDay.get(d.getKey()).size(), d.getValue().estimate()));
            merged.merge(d.getValue());
        }
        hll.put("distinct_users_by_day", byDay);
        hll.put("merge_of_daily_sketches_equals_global_sketch", merged.estimate() == hllUsers.estimate());
        Map<String, Object> byCat = new LinkedHashMap<>();
        double worst = 0, sumAbs = 0;
        for (var c : hllClickersByCategory.entrySet()) {
            int exact = exactClickersByCategory.get(c.getKey()).size();
            double rel = Math.abs(c.getValue().estimate() - exact) / exact;
            worst = Math.max(worst, rel);
            sumAbs += rel;
            byCat.put(c.getKey(), cmp(exact, c.getValue().estimate()));
        }
        hll.put("distinct_clickers_by_category", byCat);
        hll.put("category_mean_abs_rel_error", round(sumAbs / byCat.size(), 5));
        hll.put("category_max_abs_rel_error", round(worst, 5));
        report.put("hyperloglog", hll);

        // ---- Count-Min heavy hitters vs exact top-K -------------------------------------------
        List<Map.Entry<Integer, Long>> exactTop = new ArrayList<>(exactClicks.entrySet());
        exactTop.sort((a, b) -> b.getValue().equals(a.getValue()) ? Integer.compare(a.getKey(), b.getKey()) : Long.compare(b.getValue(), a.getValue()));
        Set<Long> exactTopKeys = new HashSet<>();
        for (int i = 0; i < TOP_K; i++) exactTopKeys.add((long) exactTop.get(i).getKey());
        long kthCount = exactTop.get(TOP_K - 1).getValue();
        List<long[]> approxTop = trending.top();
        int hit = 0, tiedHit = 0;
        double maxOver = 0;
        try (BufferedWriter w = Files.newBufferedWriter(out.resolve("top_clicked_articles.csv"))) {
            w.write("rank,news_id,category,estimated_clicks,exact_clicks,in_exact_top_k\n");
            int rank = 0;
            for (long[] e : approxTop) {
                long exact = exactClicks.getOrDefault((int) e[0], 0L);
                boolean in = exactTopKeys.contains(e[0]);
                if (in) hit++;
                if (in || exact >= kthCount) tiedHit++;
                maxOver = Math.max(maxOver, (double) (e[1] - exact) / exact);
                w.write((++rank) + ",N" + e[0] + "," + catalog.categoryOf((int) e[0]) + "," + e[1] + "," + exact + "," + in + "\n");
            }
        }
        long overcountSum = 0, overMax = 0;
        for (var e : exactClicks.entrySet()) {
            long d = trending.estimate(e.getKey()) - e.getValue();
            if (d < 0) throw new IllegalStateException("CMS under-counted, impossible");
            overcountSum += d;
            overMax = Math.max(overMax, d);
        }
        Map<String, Object> cms = new LinkedHashMap<>();
        cms.put("k", TOP_K);
        cms.put("width", trending.sketch().width());
        cms.put("depth", trending.sketch().depth());
        cms.put("sketch_bytes", trending.sketch().sizeBytes());
        cms.put("distinct_clicked_articles", exactClicks.size());
        cms.put("stream_clicks", trending.sketch().totalCount());
        cms.put("recall_at_k_vs_exact", round((double) hit / TOP_K, 4));
        cms.put("recall_at_k_counting_ties_at_kth", round((double) tiedHit / TOP_K, 4));
        cms.put("max_rel_overcount_in_top_k", round(maxOver, 5));
        cms.put("mean_abs_overcount_all_articles", round((double) overcountSum / exactClicks.size(), 4));
        cms.put("max_abs_overcount_all_articles", overMax);
        cms.put("never_undercounts", true);
        report.put("count_min_top_k", cms);

        // ---- Bloom filter vs exact HashSet on (user, article) exposures -----------------------
        report.put("bloom_vs_hashset", benchDedup(Arrays.copyOf(exposureKeys, nKeys)));
        exposureKeys = null;

        // ---- Windowed CTR with watermark ------------------------------------------------------
        // (a) consuming the export in file order, as a naive streaming job would
        Map<String, Object> win = new LinkedHashMap<>();
        Map<String, Object> naive = new LinkedHashMap<>();
        for (int i = 0; i < windows.size(); i++) {
            WindowedCtr w = windows.get(i);
            TreeMap<Long, long[]> res = w.finish();
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("late_events_dropped", w.lateEvents());
            m.put("late_share", round((double) w.lateEvents() / eventCount, 5));
            m.put("windows_emitted", res.size());
            naive.put("allowed_lateness_" + LATENESS_SEC[i] + "s", m);
        }
        win.put("arrival_order_replay", naive);
        // (b) remediation: bounded-memory re-sort by event time, then window with zero lateness
        WindowedCtr ordered = new WindowedCtr(3600, 0);
        long tOrd = System.nanoTime();
        try (timeSorter) {
            var it = timeSorter.sorted();
            while (it.hasNext()) {
                Event e = it.next();
                ordered.accept(e.tsEpochSec(), e.clicked());
            }
        }
        TreeMap<Long, long[]> complete = ordered.finish();
        long windowed = 0;
        for (long[] a : complete.values()) windowed += a[0];
        Map<String, Object> fixed = new LinkedHashMap<>();
        fixed.put("late_events_dropped", ordered.lateEvents());
        fixed.put("windows_emitted", complete.size());
        fixed.put("events_in_windows", windowed);
        fixed.put("reconciles_with_batch_count", windowed == eventCount);
        fixed.put("sort_plus_window_seconds", round((System.nanoTime() - tOrd) / 1e9, 2));
        win.put("event_time_reordered_replay", fixed);
        report.put("hourly_window_lateness", win);
        try (BufferedWriter w = Files.newBufferedWriter(out.resolve("hourly_ctr.csv"))) {
            w.write("window_start_epoch,impressions,clicks,ctr\n");
            for (var e : complete.entrySet()) {
                long[] a = e.getValue();
                w.write(e.getKey() + "," + a[0] + "," + a[1] + "," + String.format(Locale.US, "%.6f", (double) a[1] / a[0]) + "\n");
            }
        }

        // ---- External sort + sessionization ---------------------------------------------------
        long ts = System.nanoTime();
        int runs;
        long sessionsN, sessionEvents;
        List<Long> durations = new ArrayList<>();
        long[] sessAgg = new long[4]; // impressions, slots, clicks, sessions with >=1 click
        try (sorter) {
            var it = sorter.sorted();
            runs = sorter.runCount();
            long[] count = {0};
            sessionEvents = new Sessionizer(30 * 60).run(it, s -> {
                count[0]++;
                durations.add(s.durationSec());
                sessAgg[0] += s.impressions();
                sessAgg[1] += s.slots();
                sessAgg[2] += s.clicks();
                if (s.clicks() > 0) sessAgg[3]++;
            });
            sessionsN = count[0];
        }
        double sortSec = (System.nanoTime() - ts) / 1e9;
        durations.sort(null);
        Map<String, Object> sess = new LinkedHashMap<>();
        sess.put("gap_minutes", 30);
        sess.put("sorted_runs_spilled", runs);
        sess.put("run_size_events", 500_000);
        sess.put("events_merged", sessionEvents);
        sess.put("merge_plus_sessionize_seconds", round(sortSec, 2));
        sess.put("sessions", sessionsN);
        sess.put("impressions_per_session_mean", round((double) sessAgg[0] / sessionsN, 3));
        sess.put("session_ctr", round((double) sessAgg[2] / sessAgg[1], 5));
        // MIND-small only keeps impressions with >= 1 click and samples impressions per user,
        // so most "sessions" are a single impression; report the multi-impression subset separately.
        List<Long> multi = durations.stream().filter(d -> d > 0).toList();
        sess.put("multi_impression_sessions", multi.size());
        sess.put("multi_impression_sessions_share", round((double) multi.size() / sessionsN, 4));
        sess.put("multi_impression_duration_sec_p50", multi.get(multi.size() / 2));
        sess.put("multi_impression_duration_sec_p90", multi.get((int) (multi.size() * 0.9)));
        report.put("sessionization", sess);

        String json = toJson(report, 0);
        Files.writeString(out.resolve("report.json"), json + "\n");
        System.out.println(json);
    }

    private static Map<String, Object> benchDedup(long[] keys) {
        Map<String, Object> m = new LinkedHashMap<>();
        long exactUnique;
        long t0;
        // exact
        long before = usedHeap();
        t0 = System.nanoTime();
        HashSet<Long> set = new HashSet<>();
        for (long k : keys) set.add(k);
        double setSec = (System.nanoTime() - t0) / 1e9;
        long setBytes = usedHeap() - before;
        exactUnique = set.size();
        // probe set: (user, article) pairs that do not occur in the data, to measure false positives
        long[] absent = new long[1_000_000];
        int a = 0;
        java.util.SplittableRandom rnd = new java.util.SplittableRandom(7);
        while (a < absent.length) {
            long k = ((long) (1 + rnd.nextInt(100_000)) << 32) | (1 + rnd.nextInt(130_000));
            if (!set.contains(k)) absent[a++] = k;
        }
        set = null;
        usedHeap();

        m.put("stream_exposures", keys.length);
        m.put("exact_unique_user_article_pairs", exactUnique);
        m.put("repeat_exposure_share", round(1 - (double) exactUnique / keys.length, 4));
        m.put("hashset_heap_bytes_measured", setBytes);
        m.put("hashset_seconds", round(setSec, 3));
        for (double fpp : new double[]{0.01, 0.001}) {
            BloomFilter bf = new BloomFilter(exactUnique, fpp);
            t0 = System.nanoTime();
            long flaggedSeen = 0;
            for (long k : keys) if (bf.putIfAbsentReportSeen(k)) flaggedSeen++;
            double bfSec = (System.nanoTime() - t0) / 1e9;
            long falseDupes = flaggedSeen - (keys.length - exactUnique);
            long fp = 0;
            for (long k : absent) if (bf.mightContain(k)) fp++;
            Map<String, Object> b = new LinkedHashMap<>();
            b.put("target_fpp", fpp);
            b.put("bits", bf.bits());
            b.put("hash_functions", bf.hashFunctions());
            b.put("bytes", bf.sizeBytes());
            b.put("memory_vs_hashset", round((double) bf.sizeBytes() / setBytes, 4));
            b.put("seconds", round(bfSec, 3));
            b.put("first_seen_items_wrongly_flagged_duplicate", falseDupes);
            b.put("measured_fpp_on_1M_absent_pairs", round((double) fp / absent.length, 5));
            m.put("bloom_fpp_" + fpp, b);
        }
        return m;
    }

    private static long usedHeap() {
        Runtime rt = Runtime.getRuntime();
        for (int i = 0; i < 4; i++) {
            System.gc();
            try {
                Thread.sleep(50);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
        return rt.totalMemory() - rt.freeMemory();
    }

    private static int compareEventTime(Event a, Event b) {
        int c = Long.compare(a.tsEpochSec(), b.tsEpochSec());
        if (c != 0) return c;
        c = Integer.compare(a.impressionId(), b.impressionId());
        return c != 0 ? c : Integer.compare(a.position(), b.position());
    }

    private static Map<String, Object> cmp(long exact, double est) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("exact", exact);
        m.put("estimate", Math.round(est));
        m.put("rel_error", round((est - exact) / exact, 5));
        return m;
    }

    private static String day(long epoch) {
        return java.time.Instant.ofEpochSecond(epoch).atZone(java.time.ZoneOffset.UTC).toLocalDate().toString();
    }

    private static double round(double v, int places) {
        double s = Math.pow(10, places);
        return Math.round(v * s) / s;
    }

    private static String sha256Hex(String s) throws Exception {
        return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
    }

    private static String fingerprint(Path... files) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        for (Path f : files) md.update(PartitionedWriter.sha256(f).getBytes(StandardCharsets.UTF_8));
        return java.util.HexFormat.of().formatHex(md.digest());
    }

    @SuppressWarnings("unchecked")
    private static String toJson(Object o, int indent) {
        String pad = "  ".repeat(indent + 1), end = "  ".repeat(indent);
        if (o instanceof Map<?, ?> m) {
            if (m.isEmpty()) return "{}";
            StringBuilder sb = new StringBuilder("{\n");
            int i = 0;
            for (var e : ((Map<String, Object>) m).entrySet()) {
                sb.append(pad).append('"').append(e.getKey()).append("\": ").append(toJson(e.getValue(), indent + 1));
                if (++i < m.size()) sb.append(',');
                sb.append('\n');
            }
            return sb.append(end).append('}').toString();
        }
        if (o instanceof String s) return '"' + s.replace("\"", "\\\"") + '"';
        return String.valueOf(o);
    }

    private Main() {}
}
