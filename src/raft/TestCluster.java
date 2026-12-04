package raft;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Shared helper for the local evaluation tests (ReplicationTest, LoadTest).
 *
 * - Starts/kills/restarts node processes on THIS machine (no SSH), like FailoverBench.
 * - Talks to nodes with the client protocol directly over sockets (put / get / dump),
 *   with its own retry logic, so it does not depend on ClientMain's private methods.
 *
 * Protocol assumptions (must match TcpTransport):
 *   CLIENT_PUT  (3): key, value          -> int status [, int leaderId if NOT_LEADER]
 *   CLIENT_GET  (4): key                 -> int status [, int leaderId | boolean found [, value]]
 *   CLIENT_DUMP (5): (no fields)         -> int status   (node writes kv_dump_node<id>.txt)
 */
final class TestCluster {

    static final int STATUS_OK = 0;
    static final int STATUS_NOT_LEADER = 1;
    static final int STATUS_FAILED = 2;

    private static final int CONNECT_TIMEOUT_MS = 500;
    private static final int READ_TIMEOUT_MS = 3000;
    private static final int RETRY_DELAY_MS = 50;

    final ClusterConfig config;
    private final String configPath;
    private final Map<Integer, Process> processes = new HashMap<>();

    // Best guess at the current leader, shared by all callers (-1 = unknown).
    private volatile int leaderHint = -1;

    TestCluster(String configPath) throws IOException {
        this.configPath = configPath;
        this.config = ClusterConfig.load(configPath);
        Runtime.getRuntime().addShutdownHook(new Thread(this::killAll));
    }

    // ================================================================ process control

    synchronized void start(int id) throws IOException {
        if (processes.containsKey(id)) {
            return;
        }
        String javaBin = System.getProperty("java.home")
                + File.separator + "bin" + File.separator + "java";
        ProcessBuilder pb = new ProcessBuilder(
                javaBin, "-cp", System.getProperty("java.class.path"),
                "raft.NodeMain", String.valueOf(id), configPath);
        pb.redirectErrorStream(true);
        // Output to a file: an unread pipe would eventually freeze the node.
        pb.redirectOutput(ProcessBuilder.Redirect.appendTo(new File("test-node" + id + ".out")));
        processes.put(id, pb.start());
    }

    void startAll() throws IOException {
        for (int id : config.allIds()) {
            start(id);
        }
    }

    /** Hard kill (SIGKILL), equivalent to a crash. */
    synchronized void kill(int id) throws InterruptedException {
        Process p = processes.remove(id);
        if (p != null) {
            p.destroyForcibly();
            p.waitFor(5, TimeUnit.SECONDS);
        }
    }

    synchronized void killAll() {
        for (Process p : processes.values()) {
            p.destroyForcibly();
        }
        processes.clear();
    }

    synchronized List<Integer> runningIds() {
        return new ArrayList<>(processes.keySet());
    }

    /** Fail fast if a node died on its own (e.g. port already in use). */
    synchronized List<Integer> deadOnTheirOwn() {
        List<Integer> dead = new ArrayList<>();
        for (Map.Entry<Integer, Process> e : processes.entrySet()) {
            if (!e.getValue().isAlive()) {
                dead.add(e.getKey());
            }
        }
        return dead;
    }

    static void deleteFiles(String glob) throws IOException {
        try (DirectoryStream<Path> files = Files.newDirectoryStream(Paths.get("."), glob)) {
            for (Path f : files) {
                Files.deleteIfExists(f);
            }
        }
    }

    // ================================================================ raw protocol

    static final class Reply {
        final int status;
        final int leaderId;
        final boolean found;
        final String value;

        Reply(int status, int leaderId, boolean found, String value) {
            this.status = status;
            this.leaderId = leaderId;
            this.found = found;
            this.value = value;
        }

        static Reply failed() {
            return new Reply(STATUS_FAILED, -1, false, null);
        }
    }

    private static Socket open(InetSocketAddress address) throws IOException {
        Socket s = new Socket();
        s.connect(address, CONNECT_TIMEOUT_MS);
        s.setSoTimeout(READ_TIMEOUT_MS);
        return s;
    }

    static Reply rawPut(InetSocketAddress address, String key, String value) {
        try (Socket s = open(address)) {
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            DataInputStream in = new DataInputStream(s.getInputStream());
            out.writeInt(MessageType.CLIENT_PUT);
            out.writeUTF(key);
            out.writeUTF(value);
            out.flush();
            int status = in.readInt();
            int leaderId = (status == STATUS_NOT_LEADER) ? in.readInt() : -1;
            return new Reply(status, leaderId, false, null);
        } catch (IOException e) {
            return Reply.failed();
        }
    }

    static Reply rawGet(InetSocketAddress address, String key) {
        try (Socket s = open(address)) {
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            DataInputStream in = new DataInputStream(s.getInputStream());
            out.writeInt(MessageType.CLIENT_GET);
            out.writeUTF(key);
            out.flush();
            int status = in.readInt();
            if (status == STATUS_NOT_LEADER) {
                return new Reply(status, in.readInt(), false, null);
            }
            if (status == STATUS_OK) {
                boolean found = in.readBoolean();
                String value = found ? in.readUTF() : null;
                return new Reply(status, -1, found, value);
            }
            return new Reply(status, -1, false, null);
        } catch (IOException e) {
            return Reply.failed();
        }
    }

    static Reply rawDump(InetSocketAddress address) {
        try (Socket s = open(address)) {
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            DataInputStream in = new DataInputStream(s.getInputStream());
            out.writeInt(MessageType.CLIENT_DUMP);
            out.flush();
            return new Reply(in.readInt(), -1, false, null);
        } catch (IOException e) {
            return Reply.failed();
        }
    }

    // ================================================================ retrying client ops

    private interface Op {
        Reply send(InetSocketAddress address);
    }

    /** Client-style retry: follow NOT_LEADER hints, otherwise rotate through nodes. */
    private Reply withRetry(Op op, long timeoutMs) throws InterruptedException {
        List<Integer> ids = config.allIds();
        int target = (leaderHint != -1) ? leaderHint : ids.get(0);
        long deadline = System.currentTimeMillis() + timeoutMs;

        while (System.currentTimeMillis() < deadline) {
            Reply r = op.send(config.addressOf(target));

            if (r.status == STATUS_OK) {
                leaderHint = target;
                return r;
            }
            if (r.status == STATUS_NOT_LEADER && ids.contains(r.leaderId)
                    && r.leaderId != target) {
                target = r.leaderId;
                continue;
            }
            int next = (ids.indexOf(target) + 1) % ids.size();
            target = ids.get(next);
            Thread.sleep(RETRY_DELAY_MS);
        }
        return Reply.failed();
    }

    /** True only if the cluster acknowledged the put. */
    boolean put(String key, String value, long timeoutMs) throws InterruptedException {
        return withRetry(a -> rawPut(a, key, value), timeoutMs).status == STATUS_OK;
    }

    /** OK reply (found/value set) or a FAILED reply on timeout. */
    Reply get(String key, long timeoutMs) throws InterruptedException {
        return withRetry(a -> rawGet(a, key), timeoutMs);
    }

    /** Waits until some node answers a GET as leader; returns its id or -1. */
    int waitForLeader(long timeoutMs) throws InterruptedException {
        Reply r = get("__probe__", timeoutMs);
        return (r.status == STATUS_OK) ? leaderHint : -1;
    }

    // ================================================================ store dumps

    /**
     * Ask every node to dump its store, then read the files back.
     * Returns node id -> file lines; a node that did not answer maps to null.
     */
    Map<Integer, List<String>> dumpAll() throws IOException {
        Map<Integer, List<String>> dumps = new HashMap<>();
        for (int id : config.allIds()) {
            Reply r = rawDump(config.addressOf(id));
            Path file = Paths.get("kv_dump_node" + id + ".txt");
            if (r.status == STATUS_OK && Files.exists(file)) {
                dumps.put(id, Files.readAllLines(file));
            } else {
                dumps.put(id, null);
            }
        }
        return dumps;
    }

    /** Prints a per-node comparison; true if every node produced an identical dump. */
    static boolean allIdentical(Map<Integer, List<String>> dumps) {
        List<String> reference = null;
        int referenceId = -1;
        boolean ok = true;

        for (Map.Entry<Integer, List<String>> e : dumps.entrySet()) {
            List<String> lines = e.getValue();
            if (lines == null) {
                System.out.println("  node " + e.getKey() + ": NO DUMP (node did not answer)");
                ok = false;
                continue;
            }
            if (reference == null) {
                reference = lines;
                referenceId = e.getKey();
                System.out.println("  node " + e.getKey() + ": " + lines.size() + " keys (reference)");
            } else if (lines.equals(reference)) {
                System.out.println("  node " + e.getKey() + ": " + lines.size()
                        + " keys, identical to node " + referenceId);
            } else {
                System.out.println("  node " + e.getKey() + ": " + lines.size()
                        + " keys, DIFFERS from node " + referenceId);
                ok = false;
            }
        }
        return ok;
    }
}