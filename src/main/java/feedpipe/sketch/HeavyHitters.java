package feedpipe.sketch;

import java.util.Comparator;
import java.util.List;

/**
 * Streaming top-K: a Count-Min Sketch estimates every key's running count, and a size-K indexed
 * min-heap keeps the K keys with the largest estimates seen so far. Memory is the sketch plus K
 * heap slots, independent of how many distinct keys the stream contains.
 */
public final class HeavyHitters {
    private final CountMinSketch cms;
    private final IndexedMinHeap heap;
    private final int k;

    public HeavyHitters(int k, double eps, double delta) {
        this.k = k;
        this.cms = new CountMinSketch(eps, delta, true);
        this.heap = new IndexedMinHeap(k);
    }

    public void add(long key) {
        long est = cms.add(key, 1);
        if (heap.contains(key)) {
            heap.update(key, est);
        } else if (heap.size() < k) {
            heap.insert(key, est);
        } else if (est > heap.minPriority()) {
            heap.pollMin();
            heap.insert(key, est);
        }
    }

    /** Top-K as [key, estimatedCount], largest first. */
    public List<long[]> top() {
        List<long[]> e = heap.entries();
        e.sort(Comparator.comparingLong((long[] x) -> x[1]).reversed().thenComparingLong(x -> x[0]));
        return e;
    }

    public long estimate(long key) {
        return cms.estimate(key);
    }

    public CountMinSketch sketch() {
        return cms;
    }
}
