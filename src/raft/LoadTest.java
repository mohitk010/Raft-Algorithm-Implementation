package raft;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/*
 Evaluation Test 4: no acknowledged write is lost while up to 2 of 5 nodes fail.
*/
public class LoadTest {

    private static final int KEY_SPACE = 200;           // keys w0..w199, overwritten repeatedly
    private static final long PUT_TIMEOUT_MS = 5000;
    private static final long READ_TIMEOUT_MS = 10000;

    // Per key: latest acknowledged value, and values attempted after it without an ack.
    private static final Map<String, String> lastAcked = new HashMap<>();
    private static final Map<String, Set<String>> unackedAfter = new HashMap<>();

        /** Quiet check: every node answered and all dumps are equal. */
    private static boolean allSame(Map<Integer, List<String>> dumps) {
        List<String> first = null;
        for (List<String> d : dumps.values()) {
            if (d == null) {
                return false;
            }
            if (first == null) {
                first = d;
            } else if (!d.equals(first)) {
                return false;
            }
        }
        return true;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.out.println("Usage: java -cp out raft.LoadTest <configPath> [durationSeconds]");
            return;
        }
        int durationSec = (args.length >= 2) ? Integer.parseInt(args[1]) : 40;

        TestCluster.deleteFiles("node-*.state*");
        TestCluster.deleteFiles("kv_dump_node*.txt");
        TestCluster.deleteFiles("test-node*.out");
        TestCluster.deleteFiles("event_log_node*.txt");

        TestCluster cluster = new TestCluster(args[0]);
        List<Integer> ids = cluster.config.allIds();

        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicInteger attempted = new AtomicInteger();
        AtomicInteger acked = new AtomicInteger();
        AtomicInteger kills = new AtomicInteger();

        try {
            cluster.startAll();
            System.out.println("Started nodes " + ids + ", waiting for a leader...");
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
            System.out.println("Leader: node " + leader + ". Running for " + durationSec + " s...\n");

            // ------------------------------------------------------ writer
            Thread writer = new Thread(() -> {
                int i = 0;
                while (!stop.get()) {
                    String key = "w" + (i % KEY_SPACE);
                    String value = "v" + i;
                    i++;
                    attempted.incrementAndGet();
                    try {
                        boolean ok = cluster.put(key, value, PUT_TIMEOUT_MS);
                        synchronized (lastAcked) {
                            if (ok) {
                                lastAcked.put(key, value);
                                unackedAfter.remove(key);
                                acked.incrementAndGet();
                            } else {
                                unackedAfter.computeIfAbsent(key, k -> new HashSet<>()).add(value);
                            }
                        }
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            }, "writer");

            // ------------------------------------------------------ chaos
            Thread chaos = new Thread(() -> {
                ThreadLocalRandom rnd = ThreadLocalRandom.current();
                try {
                    Thread.sleep(2000);
                    while (!stop.get()) {
                        // Kill 1 or 2 distinct random nodes (never more than 2 down).
                        List<Integer> shuffled = new ArrayList<>(ids);
                        Collections.shuffle(shuffled);
                        int howMany = 1 + rnd.nextInt(2);
                        List<Integer> victims = shuffled.subList(0, howMany);

                        for (int v : victims) {
                            cluster.kill(v);
                            kills.incrementAndGet();
                        }
                        System.out.println("  chaos: killed " + victims);

                        Thread.sleep(2000 + rnd.nextInt(2000));   // stay down 2-4 s

                        for (int v : victims) {
                            cluster.start(v);
                        }
                        System.out.println("  chaos: restarted " + victims
                                + "  (acked so far: " + acked.get() + ")");

                        Thread.sleep(2000 + rnd.nextInt(2000));   // healthy for 2-4 s
                    }
                } catch (InterruptedException e) {
                    // stopping
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }, "chaos");

            writer.start();
            chaos.start();
            Thread.sleep(durationSec * 1000L);

            stop.set(true);
            chaos.interrupt();
            chaos.join();
            writer.join();

            // ------------------------------------------------------ recover everything
            cluster.startAll();   // restarts any node still down
            System.out.println("\nLoad stopped. Attempted " + attempted.get()
                    + " puts, acknowledged " + acked.get() + ", kills: " + kills.get());
            if (cluster.waitForLeader(15000) == -1) {
                System.out.println("FAIL: no leader after recovery.");
                return;
            }
            Thread.sleep(2000);   // let restarted nodes catch up

            // ------------------------------------------------------ verify acked writes
            System.out.println("Reading back " + lastAcked.size() + " keys with acknowledged writes...");
            int lost = 0;
            int acceptedLaterUnacked = 0;
            int unreadable = 0;

            for (Map.Entry<String, String> e : lastAcked.entrySet()) {
                String key = e.getKey();
                TestCluster.Reply r = cluster.get(key, READ_TIMEOUT_MS);

                if (r.status != TestCluster.STATUS_OK) {
                    unreadable++;
                    System.out.println("  UNREADABLE: " + key);
                    continue;
                }
                String actual = r.found ? r.value : null;
                Set<String> later = unackedAfter.getOrDefault(key, Collections.<String>emptySet());

                if (e.getValue().equals(actual)) {
                    continue;
                } else if (actual != null && later.contains(actual)) {
                    acceptedLaterUnacked++;   // a timed-out put that still committed: allowed
                } else {
                    lost++;
                    System.out.println("  LOST: " + key + " expected " + e.getValue()
                            + " (or a later unacked value), got " + actual);
                }
            }

            // ------------------------------------------------------ identical stores
                        // ------------------------------------------------------ identical stores
            System.out.println("\nWaiting for all stores to converge (up to 60 s)...");
            long convergeStart = System.currentTimeMillis();
            Map<Integer, List<String>> dumps = cluster.dumpAll();
            while (!allSame(dumps) && System.currentTimeMillis() - convergeStart < 60000) {
                Thread.sleep(2000);
                dumps = cluster.dumpAll();
            }
            long convergeMs = System.currentTimeMillis() - convergeStart;

            System.out.println("Final store comparison:");
            boolean identical = TestCluster.allIdentical(dumps);
            System.out.println(identical
                    ? "All stores converged " + convergeMs + " ms after the readback"
                    : "Stores did NOT converge within 60 s");

            // ------------------------------------------------------ verdict
            boolean pass = lost == 0 && unreadable == 0 && identical;
            System.out.println("\n========== TEST 4: " + (pass ? "PASS" : "FAIL") + " ==========");
            System.out.println("Duration                    : " + durationSec + " s");
            System.out.println("Node kills (1-2 at a time)  : " + kills.get());
            System.out.println("Puts attempted              : " + attempted.get());
            System.out.println("Puts acknowledged           : " + acked.get());
            System.out.println("Keys verified               : " + lastAcked.size());
            System.out.println("Acknowledged writes LOST    : " + lost);
            System.out.println("Unreadable keys             : " + unreadable);
            System.out.println("Later unacked value applied : " + acceptedLaterUnacked
                    + " (allowed: timed-out put that still committed)");
            System.out.println("All stores identical after failures: " + identical);

        } finally {
            stop.set(true);
            cluster.killAll();
        }
    }
}