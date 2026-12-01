package raft;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/** Results of the RequestVote RPC (Figure 2). */
public final class RequestVoteReply {
    private final int term;             // receiver's currentTerm, so a stale candidate can update itself
    private final boolean voteGranted;  // true if the candidate received the vote

    public RequestVoteReply(int term, boolean voteGranted) {
        this.term = term;
        this.voteGranted = voteGranted;
    }

    public int getTerm()           { return term; }
    public boolean isVoteGranted() { return voteGranted; }

    public void write(DataOutputStream out) throws IOException{
        out.writeInt(term);
        out.writeBoolean(voteGranted);
    }
   
    public static RequestVoteReply read(DataInputStream in) throws IOException {
        int term = in.readInt();
        boolean voteGranted = in.readBoolean();

        return new RequestVoteReply(
            term,
            voteGranted
        );
    }
}