package feedpipe.sort;

import feedpipe.model.Event;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;

/**
 * Bounded-memory sort: buffer at most {@code runSize} events, sort each buffer and spill it to
 * disk as a sorted run, then k-way merge the runs with a priority queue of run heads.
 * Memory is O(runSize + numberOfRuns) regardless of input size.
 */
public final class ExternalSorter implements Closeable {
    private final Path workDir;
    private final int runSize;
    private final Comparator<Event> order;
    private final List<Path> runs = new ArrayList<>();
    private final List<Event> buffer;
    private long written;

    public ExternalSorter(Path workDir, int runSize, Comparator<Event> order) throws IOException {
        this.workDir = Files.createDirectories(workDir);
        this.runSize = runSize;
        this.order = order;
        this.buffer = new ArrayList<>(runSize);
    }

    public void add(Event e) throws IOException {
        buffer.add(e);
        written++;
        if (buffer.size() == runSize) spill();
    }

    private void spill() throws IOException {
        if (buffer.isEmpty()) return;
        buffer.sort(order);
        Path run = workDir.resolve("run-" + runs.size() + ".bin");
        try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(run), 1 << 16))) {
            for (Event e : buffer) write(out, e);
        }
        runs.add(run);
        buffer.clear();
    }

    public int runCount() {
        return runs.size();
    }

    public long count() {
        return written;
    }

    /** Finishes input and returns an iterator over all events in sorted order. */
    public Iterator<Event> sorted() throws IOException {
        spill();
        List<RunReader> readers = new ArrayList<>();
        for (Path p : runs) readers.add(new RunReader(p));
        PriorityQueue<RunReader> pq = new PriorityQueue<>((a, b) -> order.compare(a.head, b.head));
        for (RunReader r : readers) if (r.advance()) pq.add(r);

        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return !pq.isEmpty();
            }

            @Override
            public Event next() {
                RunReader r = pq.poll();
                if (r == null) throw new NoSuchElementException();
                Event e = r.head;
                try {
                    if (r.advance()) pq.add(r);
                    else r.close();
                } catch (IOException ex) {
                    throw new java.io.UncheckedIOException(ex);
                }
                return e;
            }
        };
    }

    @Override
    public void close() throws IOException {
        for (Path p : runs) Files.deleteIfExists(p);
    }

    static void write(DataOutputStream out, Event e) throws IOException {
        out.writeInt(e.impressionId());
        out.writeInt(e.userId());
        out.writeLong(e.tsEpochSec());
        out.writeInt(e.newsId());
        out.writeShort(e.position());
        out.writeByte(e.clicked() ? 1 : 0);
    }

    private static final class RunReader implements Closeable {
        private final DataInputStream in;
        Event head;

        RunReader(Path p) throws IOException {
            in = new DataInputStream(new BufferedInputStream(Files.newInputStream(p), 1 << 16));
        }

        boolean advance() throws IOException {
            try {
                int imp = in.readInt();
                int user = in.readInt();
                long ts = in.readLong();
                int news = in.readInt();
                int pos = in.readShort();
                boolean clk = in.readByte() == 1;
                head = new Event(imp, user, ts, news, pos, clk);
                return true;
            } catch (EOFException eof) {
                head = null;
                return false;
            }
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }
}
