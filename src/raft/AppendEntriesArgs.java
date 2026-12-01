package raft;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/** Arguments of the AppendEntries RPC (Figure 2). An empty entries list is a heartbeat. */
public final class AppendEntriesArgs {
    private final int term;                 // leader's term
    private final int leaderId;             // so followers can redirect clients
    private final int prevLogIndex;         // index of the entry immediately before the new ones
    private final int prevLogTerm;          // term of the entry at prevLogIndex
    private final List<LogEntry> entries;   // entries to store (empty for heartbeat)
    private final int leaderCommit;         // leader's commitIndex

    public AppendEntriesArgs(int term, int leaderId, int prevLogIndex, int prevLogTerm,
                             List<LogEntry> entries, int leaderCommit) {
        this.term = term;
        this.leaderId = leaderId;
        this.prevLogIndex = prevLogIndex;
        this.prevLogTerm = prevLogTerm;
        // defensive copy: the leader's log may keep changing after this message is built
        this.entries = Collections.unmodifiableList(new ArrayList<>(entries));
        this.leaderCommit = leaderCommit;
    }

    public int getTerm()               { return term; }
    public int getLeaderId()           { return leaderId; }
    public int getPrevLogIndex()       { return prevLogIndex; }
    public int getPrevLogTerm()        { return prevLogTerm; }
    public List<LogEntry> getEntries() { return entries; }
    public int getLeaderCommit()       { return leaderCommit; }

    public void write(DataOutputStream out) throws IOException {
        out.writeInt(term);
        out.writeInt(leaderId);
        out.writeInt(prevLogIndex);
        out.writeInt(prevLogTerm);

        // Write the number of entries first
        out.writeInt(entries.size());

        // Write each LogEntry
        for (LogEntry entry : entries) {
            entry.write(out);
        }

        out.writeInt(leaderCommit);
    }

    public static AppendEntriesArgs read(DataInputStream in) throws IOException {
        int term = in.readInt();
        int leaderId = in.readInt();
        int prevLogIndex = in.readInt();
        int prevLogTerm = in.readInt();

        // Read the number of entries
        int count = in.readInt();

        List<LogEntry> entries = new ArrayList<>();

        for (int i = 0; i < count; i++) {
            LogEntry entry = LogEntry.read(in);
            entries.add(entry);
        }

        int leaderCommit = in.readInt();

        return new AppendEntriesArgs(
            term,
            leaderId,
            prevLogIndex,
            prevLogTerm,
            entries,
            leaderCommit
        );
    }
}