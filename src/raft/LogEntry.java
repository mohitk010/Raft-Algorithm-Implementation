package raft;

/**
 * One entry in the replicated log (Figure 2, "log[]").
 * Immutable, so it is safe to share between threads and to put inside RPC messages.
 *
 * Index 0 of every node's log holds a dummy entry (term 0, null key/value) so that
 * log.get(i) matches the paper's 1-based index i.
 */
public final class LogEntry {
    private final int term;      // term when the leader received this entry
    private final String key;    // command: put(key, value)
    private final String value;

    public LogEntry(int term, String key, String value) {
        this.term = term;
        this.key = key;
        this.value = value;
    }

    public int getTerm()     { return term; }
    public String getKey()   { return key; }
    public String getValue() { return value; }

    @Override
    public String toString() {
        return "LogEntry{term=" + term + ", put(" + key + ", " + value + ")}";
    }
}