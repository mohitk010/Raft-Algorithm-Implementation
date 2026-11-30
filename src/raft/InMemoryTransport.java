package raft;

import java.util.HashMap;

public class InMemoryTransport implements Transport {
    private HashMap<Integer, Node> phoneBook = new HashMap<>();

    public void register(Node n){
        phoneBook.put(n.getNodeId(), n);
    }

    @Override 
    public RequestVoteReply sendRequestVote(int nodeId, RequestVoteArgs args){
        Node n = phoneBook.get(nodeId);
        if(n==null){
            return null;
        }
        return n.handleRequestVote(args);

    }

    @Override 
    public AppendEntriesReply sendAppendEntries(int nodeId, AppendEntriesArgs args){
        Node n = phoneBook.get(nodeId);
        if(n==null){
            return null;
        }
        return n.handleAppendEntries(args);
    }
}


