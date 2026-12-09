package feedpipe.session;

import feedpipe.model.Event;

import java.util.Iterator;

/**
 * Gap-based sessionization over events sorted by (user, time). A new session starts when the user
 * changes or when the gap since the user's previous impression exceeds {@code gapSec}.
 * Emits one summary per session to the consumer.
 */
public final class Sessionizer {

    public record Session(int userId, long start, long end, int impressions, int slots, int clicks) {
        public long durationSec() {
            return end - start;
        }
    }

    public interface Sink {
        void accept(Session s);
    }

    private final long gapSec;

    public Sessionizer(long gapSec) {
        this.gapSec = gapSec;
    }

    /** Returns the number of events consumed; throws if the input is not sorted by (user, time). */
    public long run(Iterator<Event> sorted, Sink sink) {
        long n = 0;
        Event prev = null;
        int user = -1;
        long start = 0, last = 0;
        int imps = 0, slots = 0, clicks = 0, lastImp = -1;
        while (sorted.hasNext()) {
            Event e = sorted.next();
            n++;
            if (prev != null && Event.compareUserTime(prev, e) > 0) {
                throw new IllegalStateException("input not sorted at event " + n);
            }
            boolean newSession = e.userId() != user || e.tsEpochSec() - last > gapSec;
            if (newSession) {
                if (user != -1) sink.accept(new Session(user, start, last, imps, slots, clicks));
                user = e.userId();
                start = e.tsEpochSec();
                imps = 0;
                slots = 0;
                clicks = 0;
                lastImp = -1;
            }
            if (e.impressionId() != lastImp) {
                imps++;
                lastImp = e.impressionId();
            }
            slots++;
            if (e.clicked()) clicks++;
            last = e.tsEpochSec();
            prev = e;
        }
        if (user != -1) sink.accept(new Session(user, start, last, imps, slots, clicks));
        return n;
    }
}
