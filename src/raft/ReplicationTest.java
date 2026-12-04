package raft;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Evaluation Test 2: log replication and identical stores.
 *
 * Starts all nodes on this machine, sends N puts (default 1,000) through the client protocol,
 * waits for followers to learn the final commit index, asks every node to dump its store,
 * and checks that (a) all five dumps are identical and (b) they match the expected map.
 *
 * Keys repeat (k0..k699) so some keys are overwritten and "latest value wins" is tested.
 *
 * Usage (repo root, no nodes already running on those ports):
 *   java -cp out raft.ReplicationTest <configPath> [numPuts]
 */
public class ReplicationTest {

    private static final int KEY_SPACE = 700;
    private static final long PUT_TIMEOUT_MS = 5000;

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Usage: java -cp out raft.ReplicationTest <configPath> [numPuts]");
            return;
        }
        int numPuts = (args.length >= 2) ? Integer.parseInt(args[1]) : 1000;

        TestCluster.deleteFiles("node-*.state*");
        TestCluster.deleteFiles("kv_dump_node*.txt");
        TestCluster.deleteFiles("test-node*.out");
        TestCluster.deleteFiles("event_log_node*.txt");

        TestCluster cluster = new TestCluster(args[0]);

        try {
            cluster.startAll();
            System.out.println("Started nodes " + cluster.config.allIds() + ", waiting for a leader...");

            int leader = cluster.waitForLeader(15000);
            List<Integer> crashed = cluster.deadOnTheirOwn();
            if (!crashed.isEmpty()) {
                System.out.println("FAIL: nodes " + crashed + " exited on startup "
                        + "(see test-node<id>.out, e.g. port in use).");
                return;
            }
            if (leader == -1) {
                System.out.println("FAIL: no leader elected.");
                return;
            }
            System.out.println("Leader: node " + leader);

            // ---------------------------------------------------------- 1,000 puts
            TreeMap<String, String> expected = new TreeMap<>();
            int failedPuts = 0;
            long start = System.nanoTime();

            for (int i = 0; i < numPuts; i++) {
                String key = "k" + (i % KEY_SPACE);
                String value = "v" + i;
                if (cluster.put(key, value, PUT_TIMEOUT_MS)) {
                    expected.put(key, value);
                } else {
                    failedPuts++;
                }
                if ((i + 1) % 200 == 0) {
                    System.out.println("  " + (i + 1) + " puts sent");
                }
            }

            double seconds = (System.nanoTime() - start) / 1e9;
            System.out.printf("Sent %d puts in %.2f s (%.0f puts/s), %d not acknowledged%n",
                    numPuts, seconds, numPuts / seconds, failedPuts);

            // Followers learn the last commit index from the next heartbeat(s).
            Thread.sleep(1500);

            // ---------------------------------------------------------- dumps
            System.out.println("\nDumping every node's store:");
            Map<Integer, List<String>> dumps = cluster.dumpAll();
            boolean identical = TestCluster.allIdentical(dumps);

            List<String> expectedLines = new ArrayList<>();
            for (Map.Entry<String, String> e : expected.entrySet()) {
                expectedLines.add(e.getKey() + "=" + e.getValue());
            }

            List<String> anyDump = null;
            for (List<String> d : dumps.values()) {
                if (d != null) {
                    anyDump = d;
                    break;
                }
            }
            boolean matchesExpected = expectedLines.equals(anyDump);

            System.out.println("\nExpected " + expectedLines.size() + " distinct keys; "
                    + "dump matches expected content: " + matchesExpected);
            if (!matchesExpected && anyDump != null && !anyDump.isEmpty()) {
                System.out.println("  first dump line: \"" + anyDump.get(0) + "\"  "
                        + "expected: \"" + (expectedLines.isEmpty() ? "" : expectedLines.get(0)) + "\"");
                System.out.println("  (if only the format differs, dumpStore must write key=value lines sorted by key)");
            }

            // ---------------------------------------------------------- verdict
            boolean pass = identical && matchesExpected && failedPuts == 0;
            System.out.println("\n========== TEST 2: " + (pass ? "PASS" : "FAIL") + " ==========");
            System.out.println("All " + dumps.size() + " stores identical : " + identical);
            System.out.println("Stores match expected  : " + matchesExpected);
            System.out.println("Unacknowledged puts    : " + failedPuts);
            System.out.println("Dump files: kv_dump_node<id>.txt");

        } finally {
            cluster.killAll();
        }
    }
}