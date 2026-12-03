package raft;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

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
    private final LogEntryOperation operation;

    public LogEntry(int term, String key, String value, LogEntryOperation ops) {
        this.term = term;
        this.key = key;
        this.value = value;
        this.operation = ops;
    }

    public int getTerm()     { return term; }
    public String getKey()   { return key; }
    public String getValue() { return value; }
    public LogEntryOperation getOperation() {return operation; }

    @Override
public String toString() {
    return "LogEntry{term=" + term
            + ", key='" + key + '\''
            + ", value='" + value + '\''
            + ", operation=" + operation
            + '}';
}

    public void write(DataOutputStream out) throws IOException {
        out.writeInt(term);
        out.writeUTF(key);

        out.writeBoolean(value != null);

        if (value != null) {
            out.writeUTF(value);
        }

        out.writeInt(operation.ordinal());  
    }

    public static LogEntry read(DataInputStream in) throws IOException {
        int term = in.readInt();
        String key = in.readUTF();

        String value = null;

        if (in.readBoolean()) {
            value = in.readUTF();
        }

        int operationOrdinal = in.readInt();
        LogEntryOperation operation =
                LogEntryOperation.values()[operationOrdinal];

        return new LogEntry(term, key, value, operation);
    }
}