package feedpipe.sketch;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Binary min-heap keyed by long priority with a key -> slot index, so an existing key's
 * priority can be raised in O(log n) (sift down) instead of an O(n) remove + re-insert.
 */
public final class IndexedMinHeap {
    private long[] keys;
    private long[] prio;
    private int size;
    private final Map<Long, Integer> slot = new HashMap<>();

    public IndexedMinHeap(int capacity) {
        keys = new long[capacity];
        prio = new long[capacity];
    }

    public int size() {
        return size;
    }

    public boolean contains(long key) {
        return slot.containsKey(key);
    }

    public long minPriority() {
        if (size == 0) throw new IllegalStateException("empty");
        return prio[0];
    }

    public void insert(long key, long priority) {
        if (size == keys.length) throw new IllegalStateException("full");
        if (slot.containsKey(key)) throw new IllegalArgumentException("duplicate key");
        keys[size] = key;
        prio[size] = priority;
        slot.put(key, size);
        siftUp(size++);
    }

    /** Removes the minimum and returns its key. */
    public long pollMin() {
        if (size == 0) throw new IllegalStateException("empty");
        long k = keys[0];
        swap(0, --size);
        slot.remove(k);
        if (size > 0) siftDown(0);
        return k;
    }

    /** Sets a key's priority (up or down) and restores heap order. */
    public void update(long key, long priority) {
        int i = slot.get(key);
        long old = prio[i];
        prio[i] = priority;
        if (priority < old) siftUp(i);
        else siftDown(i);
    }

    /** Snapshot of (key, priority) pairs in no particular order. */
    public List<long[]> entries() {
        List<long[]> out = new ArrayList<>(size);
        for (int i = 0; i < size; i++) out.add(new long[]{keys[i], prio[i]});
        return out;
    }

    private void siftUp(int i) {
        while (i > 0) {
            int parent = (i - 1) >>> 1;
            if (prio[i] >= prio[parent]) break;
            swap(i, parent);
            i = parent;
        }
    }

    private void siftDown(int i) {
        while (true) {
            int l = 2 * i + 1, r = l + 1, smallest = i;
            if (l < size && prio[l] < prio[smallest]) smallest = l;
            if (r < size && prio[r] < prio[smallest]) smallest = r;
            if (smallest == i) return;
            swap(i, smallest);
            i = smallest;
        }
    }

    private void swap(int a, int b) {
        if (a == b) return;
        long tk = keys[a], tp = prio[a];
        keys[a] = keys[b];
        prio[a] = prio[b];
        keys[b] = tk;
        prio[b] = tp;
        slot.put(keys[a], a);
        slot.put(keys[b], b);
    }
}
