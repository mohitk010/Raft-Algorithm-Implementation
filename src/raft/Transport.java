package raft;

/**
 * How a node talks to its peers. Node depends only on this interface, so you can plug in
 * an in-memory fake (whole cluster in one JVM, easy to drop messages) or a real network
 * implementation later without touching Node.
 *
 * Calls are blocking. Return null when the peer is unreachable or the call times out.
 * Never call these while holding the Node's lock.
 */
public interface Transport {
    RequestVoteReply sendRequestVote(int peerId, RequestVoteArgs args);

    AppendEntriesReply sendAppendEntries(int peerId, AppendEntriesArgs args);
}