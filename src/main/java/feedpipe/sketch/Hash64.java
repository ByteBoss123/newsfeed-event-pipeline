package feedpipe.sketch;

/** 64-bit mixing for integer keys, using the MurmurHash3 fmix64 finalizer. */
public final class Hash64 {
    private Hash64() {}

    public static long fmix64(long k) {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        k *= 0xc4ceb9fe1a85ec53L;
        k ^= k >>> 33;
        return k;
    }

    /** Seeded variant: distinct seeds give independent-looking hash functions. */
    public static long hash(long key, long seed) {
        return fmix64(key ^ fmix64(seed + 0x9E3779B97F4A7C15L));
    }
}
