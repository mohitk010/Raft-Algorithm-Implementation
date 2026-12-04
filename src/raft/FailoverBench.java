package raft;

import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Evaluation Test 1 / TESTING.md T10: repeated leader failover on ONE machine.
 *
 * Starts every node in the config as a child process, then N times:
 *   find the leader -> kill it (hard kill, like a crash) -> measure how long until a
 *   surviving node answers a client GET as leader -> restart the killed node -> settle.
 *
 * The measured time is CLIENT-OBSERVED failover: from the crash until the cluster serves a
 * linearizable read again. It includes the election timeout, the election itself and one
 * commit round, so it is a slightly stricter number than raw election time.
 *
 * Usage (from the repo root, with NO nodes already running on those ports):
 *   java -cp out raft.FailoverBench <configPath> <numberOfRuns>
 *
 * Output: one line per run, summary statistics, and failover_results.csv.
 * Each node's console output goes to bench-node<id>.out.
 *
 * Requires ClientMain.Result, ClientMain.sendGet and ClientMain.STATUS_OK to be
 * package-private (not private).
 */
public class FailoverBench {

    private static final int STARTUP_TIMEOUT_MS = 15000;  // first election after a cold start
    private static final int FAILOVER_TIMEOUT_MS = 10000; // give up on a single run after this
    private static final int POLL_DELAY_MS = 5;           // pause between probe rounds
    private static final int SETTLE_MS = 2000;            // let a restarted node rejoin
    private static final long GOAL_MS = 800;              // project goal for re-election

    // Child node processes, keyed by node id. Guarded by the class lock.
    private static final Map<Integer, Process> processes = new HashMap<>();

    // ---------------------------------------------------------------- process control

    private static synchronized void startNode(int id, String configPath) throws IOException {
        String javaBin = System.getProperty("java.home")
                + File.separator + "bin" + File.separator + "java";
        String classPath = System.getProperty("java.class.path");

        ProcessBuilder pb = new ProcessBuilder(
                javaBin, "-cp", classPath, "raft.NodeMain", String.valueOf(id), configPath);

        // Send output to a file. If it went to an unread pipe, the buffer would fill up
        // and the node would freeze mid-run.
        pb.redirectErrorStream(true);
        pb.redirectOutput(ProcessBuilder.Redirect.appendTo(new File("bench-node" + id + ".out")));

        processes.put(id, pb.start());
    }

    /** Hard kill (SIGKILL): the node gets no chance to do anything, like a real crash. */
    private static synchronized void killNode(int id) throws InterruptedException {
        Process p = processes.remove(id);
        if (p != null) {
            p.destroyForcibly();
            p.waitFor(5, TimeUnit.SECONDS);
        }
    }

    private static synchronized void killAll() {
        for (Process p : processes.values()) {
            p.destroyForcibly();
        }
        processes.clear();
    }

    private static void deleteStateFiles() throws IOException {
        try (DirectoryStream<Path> files =
                     Files.newDirectoryStream(Paths.get("."), "node-*.state*")) {
            for (Path file : files) {
                Files.deleteIfExists(file);
            }
        }
    }

    // ---------------------------------------------------------------- probing

    /**
     * Probe every node except those in {@code exclude} with a GET until one answers OK
     * (only the leader can). Returns that node's id, or -1 on timeout.
     */
    private static int findLeader(ClusterConfig config, Set<Integer> exclude, long timeoutMs)
            throws InterruptedException {

        long deadline = System.currentTimeMillis() + timeoutMs;

        while (System.currentTimeMillis() < deadline) {
            for (int nodeId : config.allIds()) {
                if (exclude.contains(nodeId)) {
                    continue;
                }
                InetSocketAddress address = config.addressOf(nodeId);
                ClientMain.Result result = ClientMain.sendGet(address, "__probe__");
                if (result.status == ClientMain.STATUS_OK) {
                    return nodeId;
                }
            }
            Thread.sleep(POLL_DELAY_MS);
        }
        return -1;
    }

    // ---------------------------------------------------------------- main

    public static void main(String[] args) throws Exception {

        if (args.length != 2) {
            System.out.println(
                    "Usage: java -cp out raft.FailoverBench <configPath> <numberOfRuns>");
            return;
        }

        String configPath = args[0];

        ClusterConfig config;
        try {
            config = ClusterConfig.load(configPath);
        } catch (IOException e) {
            System.err.println("Failed to load cluster configuration: " + e.getMessage());
            return;
        }

        int runs;
        try {
            runs = Integer.parseInt(args[1]);
            if (runs <= 0) {
                System.err.println("Number of runs must be positive.");
                return;
            }
        } catch (NumberFormatException e) {
            System.err.println("Invalid number of runs: " + args[1]);
            return;
        }

        // If the bench itself is stopped with Ctrl+C, don't leave node processes behind.
        Runtime.getRuntime().addShutdownHook(new Thread(FailoverBench::killAll));

        deleteStateFiles();

        List<Long> times = new ArrayList<>();
        List<String> csvRows = new ArrayList<>();
        int failedRuns = 0;

        try {
            // ---------------------------------------------------- cold start
            for (int id : config.allIds()) {
                startNode(id, configPath);
            }
            System.out.println("Started nodes " + config.allIds()
                    + "; waiting for the first leader...");

            Set<Integer> none = new HashSet<>();

            int leader = findLeader(config, none, STARTUP_TIMEOUT_MS);
            if (leader == -1) {
                System.out.println("FAIL: no leader elected after startup. "
                        + "Check bench-node*.out for errors (e.g. ports in use).");
                return;
            }
            System.out.println("Initial leader: Node " + leader + "\n");

            // ---------------------------------------------------- failover runs
            for (int run = 1; run <= runs; run++) {

                leader = findLeader(config, none, STARTUP_TIMEOUT_MS);
                if (leader == -1) {
                    System.out.println("Run " + run + ": no leader before kill, stopping.");
                    failedRuns++;
                    break;
                }

                long start = System.nanoTime();
                killNode(leader);

                int newLeader = findLeader(
                        config, Collections.singleton(leader), FAILOVER_TIMEOUT_MS);

                long elapsedMs = (System.nanoTime() - start) / 1_000_000;

                if (newLeader == -1) {
                    failedRuns++;
                    System.out.printf("Run %2d: killed node %d -> NO new leader within %d ms%n",
                            run, leader, FAILOVER_TIMEOUT_MS);
                    csvRows.add(run + "," + leader + ",-1,");
                } else {
                    times.add(elapsedMs);
                    System.out.printf("Run %2d: killed node %d -> new leader node %d in %4d ms%s%n",
                            run, leader, newLeader, elapsedMs,
                            elapsedMs > GOAL_MS ? "  (over goal)" : "");
                    csvRows.add(run + "," + leader + "," + newLeader + "," + elapsedMs);
                }

                // Restart the crashed node; it reloads its state from disk.
                startNode(leader, configPath);
                Thread.sleep(SETTLE_MS);
            }

            // ---------------------------------------------------- results
            printSummary(times, failedRuns);
            writeCsv(csvRows);

        } finally {
            killAll();
        }
    }

    // ---------------------------------------------------------------- reporting

    private static void printSummary(List<Long> times, int failedRuns) {
        System.out.println();
        System.out.println("========== FAILOVER SUMMARY ==========");

        if (times.isEmpty()) {
            System.out.println("No successful runs.");
            System.out.println("Failed runs: " + failedRuns);
            return;
        }

        List<Long> sorted = new ArrayList<>(times);
        Collections.sort(sorted);

        int n = sorted.size();
        double median = (n % 2 == 1)
                ? sorted.get(n / 2)
                : (sorted.get(n / 2 - 1) + sorted.get(n / 2)) / 2.0;

        long sum = 0;
        int overGoal = 0;
        for (long t : sorted) {
            sum += t;
            if (t > GOAL_MS) {
                overGoal++;
            }
        }

        System.out.println("Successful runs : " + n);
        System.out.println("Failed runs     : " + failedRuns);
        System.out.println("Min             : " + sorted.get(0) + " ms");
        System.out.printf ("Median          : %.1f ms%n", median);
        System.out.printf ("Mean            : %.1f ms%n", (double) sum / n);
        System.out.println("Max (worst case): " + sorted.get(n - 1) + " ms");
        System.out.println("Over " + GOAL_MS + " ms goal  : " + overGoal + " of " + n);
    }

    private static void writeCsv(List<String> rows) {
        try (PrintWriter out = new PrintWriter("failover_results.csv")) {
            out.println("run,killed_node,new_leader,failover_ms");
            for (String row : rows) {
                out.println(row);
            }
            System.out.println("\nPer-run results written to failover_results.csv");
        } catch (IOException e) {
            System.err.println("Could not write failover_results.csv: " + e.getMessage());
        }
    }
}