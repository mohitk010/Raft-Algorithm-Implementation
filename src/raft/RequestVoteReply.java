package raft;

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
}