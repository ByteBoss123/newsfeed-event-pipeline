package feedpipe.model;

/**
 * One exposure of one article to one user inside one feed impression.
 * IDs from the raw log ("U13740", "N55689") are stored as ints to keep records compact.
 */
public record Event(int impressionId, int userId, long tsEpochSec, int newsId, int position, boolean clicked) {

    /** Fixed width of the binary encoding used by the external sorter. */
    public static final int BYTES = 4 + 4 + 8 + 4 + 2 + 1;

    /** Pack (user, news) into one 64-bit key for sketches. */
    public long userNewsKey() {
        return ((long) userId << 32) | (newsId & 0xffffffffL);
    }

    /** Sort order used for sessionization: user, then event time, then impression, then slot. */
    public static int compareUserTime(Event a, Event b) {
        int c = Integer.compare(a.userId, b.userId);
        if (c != 0) return c;
        c = Long.compare(a.tsEpochSec, b.tsEpochSec);
        if (c != 0) return c;
        c = Integer.compare(a.impressionId, b.impressionId);
        if (c != 0) return c;
        return Integer.compare(a.position, b.position);
    }
}
