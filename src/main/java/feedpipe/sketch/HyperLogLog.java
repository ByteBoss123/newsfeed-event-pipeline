package feedpipe.sketch;

/**
 * HyperLogLog distinct counter (Flajolet et al. 2007) with 2^p one-byte registers.
 * Uses the linear-counting correction for small cardinalities; the large-range correction of
 * the original paper is unnecessary with 64-bit hashes. Standard error is about 1.04 / sqrt(2^p).
 * Sketches with the same p merge by register-wise max, so per-partition sketches can be combined.
 */
public final class HyperLogLog {
    private final int p;
    private final int m;
    private final byte[] registers;

    public HyperLogLog(int p) {
        if (p < 4 || p > 18) throw new IllegalArgumentException("p must be in [4,18]");
        this.p = p;
        this.m = 1 << p;
        this.registers = new byte[m];
    }

    public void add(long key) {
        long h = Hash64.hash(key, 0x5EED);
        int idx = (int) (h >>> (64 - p));
        long w = (h << p) | (1L << (p - 1)); // guard bit caps rho at 64 - p + 1
        int rho = Long.numberOfLeadingZeros(w) + 1;
        if (rho > registers[idx]) registers[idx] = (byte) rho;
    }

    public double estimate() {
        double sum = 0;
        int zeros = 0;
        for (byte r : registers) {
            sum += Math.scalb(1.0, -r);
            if (r == 0) zeros++;
        }
        double alpha = switch (m) {
            case 16 -> 0.673;
            case 32 -> 0.697;
            case 64 -> 0.709;
            default -> 0.7213 / (1 + 1.079 / m);
        };
        double e = alpha * m * (double) m / sum;
        if (e <= 2.5 * m && zeros > 0) e = m * Math.log((double) m / zeros);
        return e;
    }

    public void merge(HyperLogLog other) {
        if (other.p != p) throw new IllegalArgumentException("precision mismatch");
        for (int i = 0; i < m; i++) if (other.registers[i] > registers[i]) registers[i] = other.registers[i];
    }

    public int sizeBytes() {
        return m;
    }

    public double theoreticalStdError() {
        return 1.04 / Math.sqrt(m);
    }
}
