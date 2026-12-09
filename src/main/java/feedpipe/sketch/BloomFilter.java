package feedpipe.sketch;

/**
 * Bloom filter over 64-bit keys with Kirsch–Mitzenmacher double hashing (g_i = h1 + i*h2).
 * Sized from the expected item count n and target false-positive rate p:
 *   m = ceil(-n ln p / (ln 2)^2) bits,  k = round((m / n) ln 2) hash functions.
 */
public final class BloomFilter {
    private final long[] words;
    private final long mBits;
    private final int k;

    public BloomFilter(long expectedItems, double fpp) {
        if (expectedItems <= 0 || fpp <= 0 || fpp >= 1) throw new IllegalArgumentException();
        long m = (long) Math.ceil(-expectedItems * Math.log(fpp) / (Math.log(2) * Math.log(2)));
        this.mBits = Math.max(64, m);
        this.k = Math.max(1, (int) Math.round((double) mBits / expectedItems * Math.log(2)));
        this.words = new long[(int) ((mBits + 63) >>> 6)];
    }

    /** Inserts the key; returns true if it was (probably) already present. */
    public boolean putIfAbsentReportSeen(long key) {
        long h1 = Hash64.hash(key, 1);
        long h2 = Hash64.hash(key, 2) | 1L;
        boolean seen = true;
        for (int i = 0; i < k; i++) {
            long bit = Long.remainderUnsigned(h1 + i * h2, mBits);
            int w = (int) (bit >>> 6);
            long mask = 1L << (bit & 63);
            if ((words[w] & mask) == 0) {
                seen = false;
                words[w] |= mask;
            }
        }
        return seen;
    }

    public boolean mightContain(long key) {
        long h1 = Hash64.hash(key, 1);
        long h2 = Hash64.hash(key, 2) | 1L;
        for (int i = 0; i < k; i++) {
            long bit = Long.remainderUnsigned(h1 + i * h2, mBits);
            if ((words[(int) (bit >>> 6)] & (1L << (bit & 63))) == 0) return false;
        }
        return true;
    }

    public long sizeBytes() {
        return (long) words.length * 8;
    }

    public int hashFunctions() {
        return k;
    }

    public long bits() {
        return mBits;
    }
}
