package raft;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/** Results of the AppendEntries RPC (Figure 2). */
public final class AppendEntriesReply {
    private final int term;         // receiver's currentTerm, so a stale leader can update itself
    private final boolean success;  // true if follower had an entry matching prevLogIndex and prevLogTerm
    private final int conflictIndex; 
    public AppendEntriesReply(int term, boolean success, int conflictIndex) {
        this.term = term;
        this.success = success;
        this.conflictIndex = conflictIndex;
    }

    public AppendEntriesReply(int term, boolean success) {
    this(term, success, -1);
}

    public int getTerm()       { return term; }
    public boolean isSuccess() { return success; }

    public int getConflictIndex() { return conflictIndex; }

    public void write(DataOutputStream out) throws IOException{
        out.writeInt(term);
        out.writeBoolean(success);
    }
   
    public static AppendEntriesReply read(DataInputStream in) throws IOException {
        int term = in.readInt();
        boolean success = in.readBoolean();

        return new AppendEntriesReply(
            term,
            success
        );
    }
}