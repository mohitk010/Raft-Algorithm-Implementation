package raft;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/** Arguments of the RequestVote RPC (Figure 2), sent by candidates. */
public final class RequestVoteArgs {
    private final int term;          // candidate's term
    private final int candidateId;   // candidate requesting the vote
    private final int lastLogIndex;  // index of candidate's last log entry
    private final int lastLogTerm;   // term of candidate's last log entry

    public RequestVoteArgs(int term, int candidateId, int lastLogIndex, int lastLogTerm) {
        this.term = term;
        this.candidateId = candidateId;
        this.lastLogIndex = lastLogIndex;
        this.lastLogTerm = lastLogTerm;
    }



    public int getTerm()         { return term; }
    public int getCandidateId()  { return candidateId; }
    public int getLastLogIndex() { return lastLogIndex; }
    public int getLastLogTerm()  { return lastLogTerm; }

    public void write(DataOutputStream out) throws IOException{
        out.writeInt(term);
        out.writeInt(candidateId);
        out.writeInt(lastLogIndex);
        out.writeInt(lastLogTerm);
    }
   
    public static RequestVoteArgs read(DataInputStream in) throws IOException {
        int term = in.readInt();
        int candidateId = in.readInt();
        int lastLogIndex = in.readInt();
        int lastLogTerm = in.readInt();

        return new RequestVoteArgs(
            term,
            candidateId,
            lastLogIndex,
            lastLogTerm
        );
    }
}