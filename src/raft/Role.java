package raft;

/** The three roles a Raft node can be in (paper §5.1). A running node is always in exactly one. */
public enum Role {
    FOLLOWER,
    CANDIDATE,
    LEADER
}