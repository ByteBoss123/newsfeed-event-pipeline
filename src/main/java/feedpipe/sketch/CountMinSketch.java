package feedpipe.sketch;

/**
 * Count-Min Sketch (Cormode & Muthukrishnan 2005). Width w = ceil(e / eps), depth d = ceil(ln(1/delta)):
 * an estimate never under-counts and over-counts by more than eps * N with probability >= 1 - delta.
 * Conservative update (only raise counters that equal the current minimum) is optional and keeps the
 * same guarantee while reducing over-counting in practice.
 */
public final class CountMinSketch {
    private final int width;
    private final int depth;
    private final long[][] table;
    private final boolean conservative;
    private long total;

    public CountMinSketch(double eps, double delta, boolean conservative) {
        this.width = (int) Math.ceil(Math.E / eps);
        this.depth = (int) Math.ceil(Math.log(1 / delta));
        this.table = new long[depth][width];
        this.conservative = conservative;
    }

    /** Adds count to key and returns the new estimate. */
    public long add(long key, long count) {
        total += count;
        int[] cols = columns(key);
        if (!conservative) {
            long est = Long.MAX_VALUE;
            for (int i = 0; i < depth; i++) {
                table[i][cols[i]] += count;
                est = Math.min(est, table[i][cols[i]]);
            }
            return est;
        }
        long min = Long.MAX_VALUE;
        for (int i = 0; i < depth; i++) min = Math.min(min, table[i][cols[i]]);
        long target = min + count;
        for (int i = 0; i < depth; i++) if (table[i][cols[i]] < target) table[i][cols[i]] = target;
        return target;
    }

    public long estimate(long key) {
        int[] cols = columns(key);
        long est = Long.MAX_VALUE;
        for (int i = 0; i < depth; i++) est = Math.min(est, table[i][cols[i]]);
        return est;
    }

    private int[] columns(long key) {
        long h1 = Hash64.hash(key, 11);
        long h2 = Hash64.hash(key, 12) | 1L;
        int[] cols = new int[depth];
        for (int i = 0; i < depth; i++) cols[i] = (int) Long.remainderUnsigned(h1 + i * h2, width);
        return cols;
    }

    public long totalCount() {
        return total;
    }

    public long sizeBytes() {
        return (long) width * depth * 8;
    }

    public int width() {
        return width;
    }

    public int depth() {
        return depth;
    }
}
