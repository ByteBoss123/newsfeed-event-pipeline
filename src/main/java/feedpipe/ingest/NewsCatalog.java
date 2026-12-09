package feedpipe.ingest;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

/** Article dimension loaded from news.tsv: id -> category / subcategory. */
public final class NewsCatalog {
    private final Map<Integer, String> category = new HashMap<>();
    private final Map<Integer, String> subcategory = new HashMap<>();
    private int malformed;

    public static NewsCatalog load(Path newsTsv) throws IOException {
        NewsCatalog c = new NewsCatalog();
        try (BufferedReader r = Files.newBufferedReader(newsTsv, StandardCharsets.UTF_8)) {
            String line;
            while ((line = r.readLine()) != null) {
                String[] f = line.split("\t", -1);
                if (f.length < 3 || !BehaviorParser.isId(f[0], 'N')) {
                    c.malformed++;
                    continue;
                }
                int id = Integer.parseInt(f[0].substring(1));
                c.category.put(id, f[1]);
                c.subcategory.put(id, f[2]);
            }
        }
        return c;
    }

    public boolean contains(int newsId) {
        return category.containsKey(newsId);
    }

    public String categoryOf(int newsId) {
        return category.getOrDefault(newsId, "unknown");
    }

    public int size() {
        return category.size();
    }

    public int malformedRows() {
        return malformed;
    }
}
