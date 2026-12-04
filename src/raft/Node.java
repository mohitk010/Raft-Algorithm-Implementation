package raft;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.FileWriter;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;

/**
 * A single Raft server (Figure 2).
 *
 * Concurrency rule: every read or write of the state below happens while holding {@code lock},
 * and the lock is NEVER held during a Transport call. Pattern: lock, copy what you need into an
 * RPC message, unlock, send, re-lock to handle the reply (and re-check term/role, since things
 * may have changed while you were unlocked).
 *
 * Methods marked TODO throw UnsupportedOperationException so a missing piece fails loudly.
 */
public class Node {

    // ---------------------------------------------------------------- constants
    private static final int NO_VOTE = -1;
    private static final int NO_LEADER = -1;
    private static final int ELECTION_TIMEOUT_MIN_MS = 150;   // paper §5.6 suggests 150-300 ms
    private static final int ELECTION_TIMEOUT_MAX_MS = 300;
    private static final int HEARTBEAT_INTERVAL_MS = 50;      // must be well below the min timeout

    // ---------------------------------------------------------------- identity & wiring
    private final int nodeId;
    private final List<Integer> peerIds;      // all OTHER nodes in the cluster
    private final Transport transport;
    private final ReentrantLock lock = new ReentrantLock();
    private ScheduledExecutorService scheduler; // drives election timer + heartbeats

    private final Path stateFile;

    // ---------------------------------------------------------------- role
    private Role role;
    private int leaderId;                     // best guess at current leader, for client redirects

    // ---------------------------------------------------------------- persistent state (Figure 2)
    // In real Raft these must hit stable storage before replying to any RPC. In an in-memory
    // simulation, keeping the Node object alive across a "crash" stands in for that.
    private int currentTerm;
    private int votedFor;                     // NO_VOTE if none this term
    private final List<LogEntry> log;         // index 0 = dummy entry (term 0)

    // ---------------------------------------------------------------- volatile state, all servers
    private int commitIndex;                  // highest index known committed
    private int lastApplied;                  // highest index applied to kvStore

    // ---------------------------------------------------------------- volatile state, leaders only
    private final Map<Integer, Integer> nextIndex;   // peerId -> next log index to send
    private final Map<Integer, Integer> matchIndex;  // peerId -> highest index known replicated

    // ---------------------------------------------------------------- election bookkeeping
    private int votesReceived;
    private long electionDeadlineMillis;
    private final Random random = new Random();

    // ---------------------------------------------------------------- state machine & clients
    private final Map<String, String> kvStore;
    private final Map<Integer, CompletableFuture<Boolean>> pendingRequests; // log index -> waiting client
    private final Map<Integer, CompletableFuture<String>> pendingGets;

    // ---------------------------------------------------------------- failure simulation
    private volatile boolean alive;

    //parallel RPC calls
    private ExecutorService rpcExecutor;

    // ======================================================================== constructor

    public Node(int nodeId, List<Integer> peerIds, Transport transport) {
        this.nodeId = nodeId;
        this.stateFile = Paths.get("node-" + nodeId + ".state");
        this.peerIds = Collections.unmodifiableList(new ArrayList<>(peerIds));
        this.transport = transport;

        this.role = Role.FOLLOWER;            // every node starts as a follower (§5.2)
        this.leaderId = NO_LEADER;

        this.currentTerm = 0;
        this.votedFor = NO_VOTE;
        this.log = new ArrayList<>();
        this.log.add(new LogEntry(0, null, null, LogEntryOperation.PUT));   // dummy entry at index 0

        this.commitIndex = 0;
        this.lastApplied = 0;

        this.nextIndex = new HashMap<>();
        this.matchIndex = new HashMap<>();

        this.votesReceived = 0;
        this.kvStore = new HashMap<>();
        this.pendingRequests = new HashMap<>();
        this.pendingGets = new HashMap<>();
        this.alive = true;

        resetElectionTimer();

        lock.lock();
        try{
            loadState();
        }
        finally{
            lock.unlock();
        }
    }

    // ======================================================================== lifecycle

    /** Start the background ticker: check election timeout; if leader, send heartbeats. */
    public void start() {
        // TODO
       // throw new UnsupportedOperationException("TODO: start"); I wanna go homeeee
        scheduler = Executors.newScheduledThreadPool(2);

        rpcExecutor = Executors.newCachedThreadPool();

        scheduler.scheduleAtFixedRate(() -> {
            try{

        if (!alive) {
            return;
        }

        boolean isLeader;

        lock.lock();
        try {
            isLeader = (role == Role.LEADER);
        } finally {
            lock.unlock();
        }

        if (isLeader) {
            broadcastAppendEntries();
        }
    }
    catch(Exception e){
        e.printStackTrace();
    }
    }, 0, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);

    scheduler.scheduleAtFixedRate(() -> {
        try {
            if (!alive) {
                return;
            }

            checkElectionTimeout();

        } catch (Exception e) {
            e.printStackTrace();
        }
    }, 0, 10, TimeUnit.MILLISECONDS);
    }

    /** Stop all background work (used for clean shutdown and crash simulation). */
    public void stop() {
        // TODO
        if(scheduler != null){
            scheduler.shutdownNow();
        }
        if(rpcExecutor != null){
            rpcExecutor.shutdown();
        }
    }

    // ======================================================================== role transitions
    // Call these only while holding the lock.

    /** Step down: adopt the given term, clear vote if the term increased, become FOLLOWER. */
    private void becomeFollower(int term) {
        // TODO: "Rules for Servers, All Servers": seeing a higher term means convert to follower
        boolean changed = term > currentTerm || role != Role.FOLLOWER;
        if(term > currentTerm){
            votedFor = NO_VOTE;
            currentTerm = term;
            leaderId = NO_LEADER;
            persist();
           // EventLog.log(term, role, "Became follower");
        }
        role = Role.FOLLOWER;
        resetElectionTimer();

        if (changed) {
        EventLog.log(currentTerm, role, "Became follower");
    }
        //throw new UnsupportedOperationException("TODO: becomeFollower");
    }

    /** Increment term, vote for self, reset timer, reset vote count. */
    private void becomeCandidate() {
        //mohit version
        currentTerm++;
        votedFor = nodeId;
        role = Role.CANDIDATE;
        votesReceived = 1;
        resetElectionTimer();
        persist();
        leaderId = NO_LEADER;
        EventLog.log(currentTerm, role, "Election timeout; became candidate");
    }

    /** Initialise nextIndex/matchIndex for every peer, then send heartbeats immediately. */
    private void becomeLeader() {
        role = Role.LEADER;
        EventLog.log(currentTerm, role, "Became leader");
        leaderId = nodeId;

        //part uno
        for(int i: peerIds){
            nextIndex.put(i, lastLogIndex() + 1);
            matchIndex.put(i, 0);
        }

    }

    // ======================================================================== leader election

    /** Called by the ticker. If the deadline has passed and we are not leader, start an election. */
    private void checkElectionTimeout() {
        // TODO
       // throw new UnsupportedOperationException("TODO: checkElectionTimeout");
       boolean shouldStartElection;
        lock.lock();
        try{
            shouldStartElection = role != Role.LEADER && System.currentTimeMillis() > electionDeadlineMillis;
        }
        finally{
            lock.unlock();
        }
        if(shouldStartElection){
            startElection();
        }
    }

    /** Become candidate, then send RequestVote to every peer (outside the lock). */
    private void startElection() {
        // TODO
       // throw new UnsupportedOperationException("TODO: startElection");
       int termWhenSent;
       RequestVoteArgs requestVoteArgs;
       lock.lock();
       try{
        becomeCandidate();
            requestVoteArgs = new RequestVoteArgs(currentTerm, nodeId, lastLogIndex(), lastLogTerm());
            termWhenSent = getCurrentTerm();
       }
       finally{
        lock.unlock();
       }
       final RequestVoteArgs args = requestVoteArgs;
        final int electionTerm = termWhenSent;
       for(int peerId: peerIds){
            rpcExecutor.execute(() -> {
                RequestVoteReply requestVoteReply =  transport.sendRequestVote(peerId, args);
                if(requestVoteReply != null){
                handleRequestVoteReply(peerId, electionTerm, requestVoteReply);
            }
            });
       }
    }

    /** Process one vote reply. Ignore it if our term or role changed since we sent the request. */
    private void handleRequestVoteReply(int peerId, int termWhenSent, RequestVoteReply reply) {
        // TODO: count votes; majority -> becomeLeader; higher term in reply -> becomeFollower
       // throw new UnsupportedOperationException("TODO: handleRequestVoteReply");
       lock.lock();
       try{
        if(reply.getTerm() > getCurrentTerm()){
            becomeFollower(reply.getTerm());
            return;
        }
         // Ignore stale replies
            if (role != Role.CANDIDATE || currentTerm != termWhenSent) {
                return;
            }

            // Count granted votes
            if (reply.isVoteGranted()) {
                //EventLog.log(termWhenSent, role, "Received vote from node " + peerId + " (" + votesReceived + " of " + majority() + " needed)");
                votesReceived++;
                EventLog.log(termWhenSent, role, "Received vote from node " + peerId + " (" + votesReceived + " of " + majority() + " needed)");

                // Check if we have a majority
                if (votesReceived >= majority()) {
                    becomeLeader();
                }
            }

        } finally {
            lock.unlock();
        }
    }

    // ======================================================================== RPC handlers (receiver side)

    /** Receiver implementation of RequestVote (Figure 2). */
    public RequestVoteReply handleRequestVote(RequestVoteArgs args) {
        // TODO: term checks, votedFor check, up-to-date log check (§5.4.1), reset timer if granting
        //throw new UnsupportedOperationException("TODO: handleRequestVote");
        lock.lock();
        RequestVoteReply requestVoteReply;
        try{
            if(args.getTerm() < getCurrentTerm()){
                return new RequestVoteReply(getCurrentTerm(), false);
            }
            if(args.getTerm() > getCurrentTerm()){
                becomeFollower(args.getTerm());
            }
            if((votedFor == NO_VOTE || votedFor == args.getCandidateId()) && isCandidateLogUpToDate(args.getLastLogIndex(), args.getLastLogTerm())){
                votedFor = args.getCandidateId();
                persist();
                resetElectionTimer();

                EventLog.log(currentTerm, role, "Voted for node "+votedFor);
                return new RequestVoteReply(currentTerm, true);
            }
            return new RequestVoteReply(currentTerm, false);
        }
        finally{
            lock.unlock();
        }
    }

    /** Receiver implementation of AppendEntries (Figure 2, steps 1-5). */
    public AppendEntriesReply handleAppendEntries(AppendEntriesArgs args) {
        //  term check, reset timer, record leaderId, consistency check on prevLogIndex/Term,
        //       delete conflicting entries, append new ones, advance commitIndex, apply
        lock.lock();
        try{
            if(args.getTerm() <currentTerm){
                return new AppendEntriesReply(currentTerm, false);
            }
            becomeFollower(args.getTerm());
            leaderId = args.getLeaderId();
            if (lastLogIndex() < args.getPrevLogIndex()) {
                // My log is too short: resume right after my last entry.
                return new AppendEntriesReply(currentTerm, false, lastLogIndex() + 1);
            }
            else if (log.get(args.getPrevLogIndex()).getTerm() != args.getPrevLogTerm()) {
                // Conflicting term: skip back over that whole term at once.
                int conflictTerm = log.get(args.getPrevLogIndex()).getTerm();
                int idx = args.getPrevLogIndex();
                while (idx > 1 && log.get(idx - 1).getTerm() == conflictTerm) {
                    idx--;
                }
                return new AppendEntriesReply(currentTerm, false, idx);
            }

            if (!args.getEntries().isEmpty()) {
                EventLog.log(
                    currentTerm,
                    role,
                    "Received " + args.getEntries().size()
                        + " entries from leader: " + args.getLeaderId()
                );
            }
            boolean logChanged = false;
            // EventLog.log(currentTerm, role, "Received "+ args.getEntries().size()+" entries from leader: "+args.getLeaderId());
            for (int i = 0; i < args.getEntries().size(); i++) {

                // Entry coming from the leader
                LogEntry incoming = args.getEntries().get(i);

                // Position where this entry belongs in our log
                int index = args.getPrevLogIndex() + 1 + i;

                if (index > lastLogIndex()) {
                    // Case 1: We don't have this entry yet
                    log.add(incoming);
                    logChanged = true;
                }
                else if (log.get(index).getTerm() != incoming.getTerm()) {
                    // Case 2: We have a conflicting entry
                    log.subList(index, log.size()).clear();

                    // Replace conflicting entry with leader's entry
                    log.add(incoming);
                    logChanged = true;
                }

                
            }
            if(logChanged){
                persist();
            }

            if (args.getLeaderCommit() > commitIndex) {

                commitIndex = Math.min(
                    args.getLeaderCommit(),
                    args.getPrevLogIndex() + args.getEntries().size()
                );
                EventLog.log(currentTerm, role, "Commit index advanced to "+ commitIndex);

                applyCommittedEntries();
            }
            return new AppendEntriesReply(currentTerm, true);
        }
        finally{
            lock.unlock();
        }
    }

    // ======================================================================== log replication (leader side)

    /** Send AppendEntries to every peer: heartbeat if nothing new, otherwise entries from nextIndex. */
    private void broadcastAppendEntries() {
       for(int peerId : peerIds){
        rpcExecutor.execute(() -> {
            replicateToPeer(peerId);    
       });
       }
    }

    /** Build and send AppendEntries to one peer (build under lock, send outside it). */
    private void replicateToPeer(int peerId) {

        AppendEntriesArgs args = null;

        lock.lock();
        try{
            if(role != Role.LEADER){
                return;
            }
            int next = nextIndex.get(peerId);
            int prevLogIndex = next - 1;
            int prevLogTerm = log.get(prevLogIndex).getTerm();

            int end = Math.min(log.size(), next + 100);
            List<LogEntry> entries = log.subList(next, end);

            args = new AppendEntriesArgs(
            currentTerm,
            nodeId,
            prevLogIndex,
            prevLogTerm,
            entries,
            commitIndex
        );
        }
        finally{
            lock.unlock();
        }
        AppendEntriesReply reply = transport.sendAppendEntries(peerId, args);

        if (reply == null) {
            return;
        }

         handleAppendEntriesReply(peerId, args, reply);
    }

    /** Success -> update nextIndex/matchIndex; failure -> decrement nextIndex and retry. */
    private void handleAppendEntriesReply(int peerId, AppendEntriesArgs sent, AppendEntriesReply reply) {
         lock.lock();
        try {

            if (reply.getTerm() > currentTerm) {
                becomeFollower(reply.getTerm());
                return;
            }


            if (role != Role.LEADER || currentTerm != sent.getTerm()) {
                return;
            }

            if (reply.isSuccess()) {
                int match = sent.getPrevLogIndex() + sent.getEntries().size();

                int currentMatch = matchIndex.get(peerId);
                int newMatch = Math.max(match, currentMatch);

                matchIndex.put(peerId, newMatch);
                nextIndex.put(peerId, newMatch+1);

                advanceCommitIndex();
                applyCommittedEntries();

            } else {
                // 4. Handle failed replication
                int current = nextIndex.get(peerId);
                int hint = reply.getConflictIndex();
                int next = (hint > 0) ? Math.min(current - 1, hint) : current - 1;
                nextIndex.put(peerId, Math.max(1, next));
            }

        } finally {
            lock.unlock();
        }
    }

    /** Leader: find highest N replicated on a majority with log[N].term == currentTerm (§5.4.2). */
    private void advanceCommitIndex() {
        //commitIndex = lastLogIndex(); //older ver
        if(role != Role.LEADER){
            return;
        }
        for(int i=lastLogIndex(); i>=commitIndex+1; i--){
            if(log.get(i).getTerm() != currentTerm){
                continue;
            }
            int counter = 1;
            for(int peerId : peerIds){
                if(matchIndex.get(peerId) >=i){
                    counter++;
                }
            }
            if(counter >= majority()){
                commitIndex = i;
                  EventLog.log(currentTerm, role, "Commit index advanced to " + i);
                break;
            }
        }
    }

    /** Apply entries (lastApplied, commitIndex] to kvStore; complete any waiting client futures. */
    private void applyCommittedEntries() {
        // TODO
        while(lastApplied<commitIndex){
            lastApplied+=1;
            LogEntry entry = log.get(lastApplied);
            if(entry.getOperation() == LogEntryOperation.GET){
                CompletableFuture<String> recepit =  pendingGets.remove(lastApplied);
                if(recepit != null){
                    recepit.complete(kvStore.get(entry.getKey()));
                }
            }
            if(entry.getOperation() == LogEntryOperation.PUT){
                kvStore.put(entry.getKey(), entry.getValue());
                CompletableFuture<Boolean> recepit =  pendingRequests.remove(lastApplied);
                if(recepit != null){
                    recepit.complete(true);
                }
            }
            
        }
       // throw new UnsupportedOperationException("TODO: applyCommittedEntries");
    }

    // ======================================================================== client API

    /**
     * Client put. If not leader, return a future completed with false (client uses getLeaderId()
     * to redirect). If leader, append to log, register a pending future, and trigger replication.
     * The future completes with true once the entry is applied.
     */
    public CompletableFuture<Boolean> submitPut(String key, String value) {
        // TODO
        CompletableFuture<Boolean> future = null;
        lock.lock();
        try{
            if(role!=Role.LEADER){
                return CompletableFuture.completedFuture(false);
            }
            LogEntry entry = new LogEntry(currentTerm, key, value, LogEntryOperation.PUT);
            log.add(entry);

            persist();
            int index = log.size()-1;

            future = new CompletableFuture<>();
            pendingRequests.put(index, future);


            advanceCommitIndex();
            applyCommittedEntries();
        }
        finally{
            lock.unlock();
        }
        broadcastAppendEntries();
        return future;
       // throw new UnsupportedOperationException("TODO: submitPut");
    }

    public CompletableFuture<String> submitGet(String key) {
        CompletableFuture<String> future = null;
        lock.lock();
        try{
            if(role!=Role.LEADER){
                return null;
            }
            LogEntry entry = new LogEntry(currentTerm, key, null, LogEntryOperation.GET);
            log.add(entry);

            persist();
            int index = log.size()-1;

            future = new CompletableFuture<>();
            pendingGets.put(index, future);


            advanceCommitIndex();
            applyCommittedEntries();
        }
        finally{
            lock.unlock();
        }
        broadcastAppendEntries();
        return future;
    }

    /** Read from the local store. Note: not linearizable (see paper §8); fine for this project. */
    public String get(String key) {
        lock.lock();
        try {
            return kvStore.get(key);
        } finally {
            lock.unlock();
        }
    }

    // ======================================================================== helpers (call under lock)

    private int lastLogIndex() {
        return log.size() - 1;
    }

    private int lastLogTerm() {
        return log.get(lastLogIndex()).getTerm();
    }

    /** Votes needed to win / entries needed to commit, counting this node. */
    private int majority() {
        return (peerIds.size() + 1) / 2 + 1;
    }

    /** True if a candidate's log is at least as up-to-date as ours (§5.4.1). */
    private boolean isCandidateLogUpToDate(int candLastLogIndex, int candLastLogTerm) {
        // TODO: compare last terms first, then lengths
        //throw new UnsupportedOperationException("TODO: isCandidateLogUpToDate");
        boolean isIt = false;
        if(candLastLogTerm > lastLogTerm()){
            isIt = true;
        }
        else if (candLastLogTerm == lastLogTerm()){
            if(candLastLogIndex >= lastLogIndex()){
                isIt = true;
            }
        }
        return isIt;
    }

    /** Pick a new random deadline in [MIN, MAX) ms from now. */
    private void resetElectionTimer() {
        int timeout = ELECTION_TIMEOUT_MIN_MS
                + random.nextInt(ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS);
        electionDeadlineMillis = System.currentTimeMillis() + timeout;
    }

    // ======================================================================== accessors (tests / demo)

    public int getNodeId() { return nodeId; }

    public Role getRole() {
        lock.lock();
        try { return role; } finally { lock.unlock(); }
    }

    public int getCurrentTerm() {
        lock.lock();
        try { return currentTerm; } finally { lock.unlock(); }
    }

    public int getLeaderId() {
        lock.lock();
        try { return leaderId; } finally { lock.unlock(); }
    }

    public boolean isAlive()             { return alive; }
    public void setAlive(boolean alive)  { this.alive = alive; }

    public void tempLeader(){
        try{
            lock.lock();
        currentTerm = 1;
        becomeLeader();
        }
        finally{
            lock.unlock();
        }
    }

    private void persist(){
        lock.lock();

        try{
            Path tempFile = Paths.get(stateFile.toString() + ".tmp");

            try(DataOutputStream out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(tempFile)))){
             // Save current term
            out.writeInt(currentTerm);

            // Save who this node voted for
            out.writeInt(votedFor);

            // Save number of actual log entries (excluding dummy entry)
            out.writeInt(log.size() - 1);

            // Save log entries starting from index 1
            for (int i = 1; i < log.size(); i++) {
                log.get(i).write(out);
            }
        }
        int maxTries = 10;
        // Atomically replace the old state file
        for(int i=0; i< 10; i++){
            try{
            Files.move(
            tempFile,
            stateFile,
            StandardCopyOption.REPLACE_EXISTING,
            StandardCopyOption.ATOMIC_MOVE
            );
            break;
            }
            catch(AccessDeniedException e){
                if(i == maxTries - 1){
                    throw e;
                }
                Thread.sleep(5);
            }
        }
    }
          catch (IOException e) {
            throw new RuntimeException("Failed to persist Node " + nodeId, e);
        }
        catch (Exception e){
            throw new RuntimeException("Failed to persist Node " + nodeId, e);
        } finally {
            lock.unlock();
        }

    }

    private void loadState() {
    lock.lock();

    try {
        // No previous state exists; keep constructor defaults
        if (!Files.exists(stateFile)) {
            return;
        }

        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(Files.newInputStream(stateFile)))) {

            // Restore current term
            currentTerm = in.readInt();

            // Restore previous vote
            votedFor = in.readInt();

            // Read number of actual log entries
            int entryCount = in.readInt();

            // Restore entries (dummy entry at index 0 already exists)
            for (int i = 0; i < entryCount; i++) {
                LogEntry entry = LogEntry.read(in);
                log.add(entry);
            }
        }

    } catch (IOException e) {
        throw new RuntimeException("Failed to load Node " + nodeId + " state", e);
    } finally {
        lock.unlock();
    }
}
public void dumpStore(){
    TreeMap<String, String> nodeDump;
    lock.lock();
    try{
        nodeDump = new TreeMap<>(kvStore);
    }
    finally{
        lock.unlock();
    }
    String fileName = "kv_dump_node" + nodeId + ".txt";
    try(FileWriter writer = new FileWriter(fileName, false)){
        for(Map.Entry<String, String> entry : nodeDump.entrySet()){
            writer.write(entry.getKey() + "=" + entry.getValue()
                    + System.lineSeparator());
        }
    }
    catch(Exception e){
        e.printStackTrace();
    }
}
}