package feedpipe.stream;

import java.util.TreeMap;

/**
 * Event-time tumbling-window CTR with a watermark, in the style of Flink/Beam.
 * watermark = (max event time seen) - allowedLateness. A window [start, start+size) is finalized
 * once the watermark passes its end; events that arrive for an already-finalized window are
 * counted as late and excluded, as a production job with that lateness bound would do.
 */
public final class WindowedCtr {
    private final long windowSec;
    private final long allowedLatenessSec;
    private final TreeMap<Long, long[]> open = new TreeMap<>();   // start -> [impressions, clicks]
    private final TreeMap<Long, long[]> closed = new TreeMap<>();
    private long maxEventTime = Long.MIN_VALUE;
    private long lateEvents;
    private long onTimeEvents;

    public WindowedCtr(long windowSec, long allowedLatenessSec) {
        this.windowSec = windowSec;
        this.allowedLatenessSec = allowedLatenessSec;
    }

    public void accept(long eventTime, boolean clicked) {
        long start = Math.floorDiv(eventTime, windowSec) * windowSec;
        // Open windows past the watermark are always fired, so "window end <= watermark" means the
        // window is already finalized (or would have been) and this event is late.
        if (maxEventTime != Long.MIN_VALUE && start + windowSec <= watermark()) {
            lateEvents++;
            return;
        }
        long[] agg = open.computeIfAbsent(start, s -> new long[2]);
        agg[0]++;
        if (clicked) agg[1]++;
        onTimeEvents++;
        if (eventTime > maxEventTime) {
            maxEventTime = eventTime;
            fire();
        }
    }

    private long watermark() {
        return maxEventTime - allowedLatenessSec;
    }

    private void fire() {
        long wm = watermark();
        while (!open.isEmpty() && open.firstKey() + windowSec <= wm) {
            var e = open.pollFirstEntry();
            closed.put(e.getKey(), e.getValue());
        }
    }

    /** End of input: flush every open window. */
    public TreeMap<Long, long[]> finish() {
        closed.putAll(open);
        open.clear();
        return closed;
    }

    public long lateEvents() {
        return lateEvents;
    }

    public long onTimeEvents() {
        return onTimeEvents;
    }
}
