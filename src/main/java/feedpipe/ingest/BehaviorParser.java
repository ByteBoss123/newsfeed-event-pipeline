package feedpipe.ingest;

import feedpipe.model.Impression;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Locale;

/**
 * Validates and parses one behaviors.tsv row. Rows that fail a contract check are not dropped
 * silently: {@link #parse} returns null and {@link #lastError()} says why, so the caller can
 * route the raw row to a quarantine file.
 *
 * Row contract: impression_id \t user_id \t time \t history \t impressions
 *   impression_id : positive int
 *   user_id       : U<digits>
 *   time          : M/d/yyyy h:mm:ss AM|PM (no zone in the source; stored as-is, UTC-labelled)
 *   history       : space-separated N<digits>, may be empty (cold-start user)
 *   impressions   : space-separated N<digits>-{0|1}, at least one slot
 */
public final class BehaviorParser {
    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("M/d/yyyy h:mm:ss a", Locale.US);

    private final NewsCatalog catalog;
    private String lastError;

    public BehaviorParser(NewsCatalog catalog) {
        this.catalog = catalog;
    }

    public String lastError() {
        return lastError;
    }

    public Impression parse(String line) {
        lastError = null;
        String[] f = line.split("\t", -1);
        if (f.length != 5) return fail("field_count=" + f.length);

        int impressionId;
        try {
            impressionId = Integer.parseInt(f[0]);
        } catch (NumberFormatException e) {
            return fail("bad_impression_id");
        }
        if (impressionId <= 0) return fail("bad_impression_id");
        if (!isId(f[1], 'U')) return fail("bad_user_id");
        int userId = Integer.parseInt(f[1].substring(1));

        long ts;
        try {
            ts = LocalDateTime.parse(f[2], TS).toEpochSecond(ZoneOffset.UTC);
        } catch (DateTimeParseException e) {
            return fail("bad_timestamp");
        }

        int historyLength = 0;
        if (!f[3].isEmpty()) {
            String[] h = f[3].split(" ");
            for (String id : h) if (!isId(id, 'N')) return fail("bad_history_id");
            historyLength = h.length;
        }

        if (f[4].isEmpty()) return fail("no_slots");
        String[] slots = f[4].split(" ");
        int[] news = new int[slots.length];
        boolean[] clicked = new boolean[slots.length];
        for (int i = 0; i < slots.length; i++) {
            String s = slots[i];
            int dash = s.lastIndexOf('-');
            if (dash < 2 || dash != s.length() - 2) return fail("bad_slot_format");
            char label = s.charAt(dash + 1);
            if (label != '0' && label != '1') return fail("bad_click_label");
            String id = s.substring(0, dash);
            if (!isId(id, 'N')) return fail("bad_slot_news_id");
            news[i] = Integer.parseInt(id.substring(1));
            if (!catalog.contains(news[i])) return fail("unknown_news_id");
            clicked[i] = label == '1';
        }
        return new Impression(impressionId, userId, ts, historyLength, news, clicked);
    }

    private Impression fail(String reason) {
        lastError = reason;
        return null;
    }

    /** True for strings shaped like prefix + 1..9 digits (fits an int). */
    static boolean isId(String s, char prefix) {
        int n = s.length();
        if (n < 2 || n > 10 || s.charAt(0) != prefix) return false;
        for (int i = 1; i < n; i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') return false;
        }
        return true;
    }
}
