package feedpipe.model;

/** One parsed row of behaviors.tsv: a feed render shown to a user, with the slots and clicks. */
public record Impression(int impressionId, int userId, long tsEpochSec, int historyLength,
                         int[] newsIds, boolean[] clicked) {

    public int slots() {
        return newsIds.length;
    }
}
