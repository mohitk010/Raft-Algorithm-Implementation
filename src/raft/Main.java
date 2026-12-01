package raft;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class Main {

    public static void main(String[] args) throws Exception {

        int[] nodeIds = {1, 2, 3};
        int[] ports = {5001, 5002, 5003};

        List<Node> nodes = new ArrayList<>();
        List<TcpTransport> transports = new ArrayList<>();

        // ---------------------------------------------------------------- setup
        for (int i = 0; i < nodeIds.length; i++) {
            Map<Integer, InetSocketAddress> addresses = new HashMap<>();
            List<Integer> peerIds = new ArrayList<>();

            for (int j = 0; j < nodeIds.length; j++) {
                if (i != j) {
                    addresses.put(nodeIds[j], new InetSocketAddress("localhost", ports[j]));
                    peerIds.add(nodeIds[j]);
                }
            }

            TcpTransport transport = new TcpTransport(addresses);
            Node node = new Node(nodeIds[i], peerIds, transport);
            transport.setNode(node);              // must happen before startServer
            transport.startServer(ports[i]);

            nodes.add(node);
            transports.add(transport);
            System.out.println("Node " + nodeIds[i] + " listening on port " + ports[i]);
        }

        try {
            for (Node node : nodes) {
                node.start();
            }

            // ============================================================ TEST 1
            System.out.println("\n===== TEST 1: LEADER ELECTION =====");
            Thread.sleep(1000);
            printNodes(nodes);

            int leaderIndex = findLeader(nodes, -1);
            if (leaderIndex == -1) {
                System.out.println("FAIL: no single leader elected");
                return;
            }
            Node leader = nodes.get(leaderIndex);
            System.out.println("Leader: Node " + leader.getNodeId());

            // ============================================================ TEST 2
            System.out.println("\n===== TEST 2: PUT ON FIRST LEADER =====");
            System.out.println("put x=1 -> " + waitFor(leader.submitPut("x", "1")));
            Thread.sleep(300);   // let heartbeats carry the commit to followers
            printValues(nodes, "x");

            // ============================================================ TEST 3
            System.out.println("\n===== TEST 3: KILL LEADER (Node " + leader.getNodeId() + ") =====");
            leader.setAlive(false);
            leader.stop();
            transports.get(leaderIndex).stopServer();

            Thread.sleep(1000);
            printNodes(nodes);

            int newLeaderIndex = findLeader(nodes, leaderIndex);
            if (newLeaderIndex == -1) {
                System.out.println("FAIL: no new leader after crash");
                return;
            }
            Node newLeader = nodes.get(newLeaderIndex);
            System.out.println("New leader: Node " + newLeader.getNodeId()
                    + " (term " + newLeader.getCurrentTerm() + ")");

            // ============================================================ TEST 4
            System.out.println("\n===== TEST 4: PUT AFTER FAILOVER =====");
            System.out.println("put x=2 -> " + waitFor(newLeader.submitPut("x", "2")));
            Thread.sleep(300);
            printValues(nodes, "x");
            System.out.println("(Surviving nodes should show 2; the dead node keeps its old value.)");

        } finally {
            for (Node node : nodes) {
                node.setAlive(false);
                node.stop();
            }
            for (TcpTransport transport : transports) {
                transport.stopServer();
            }
            System.out.println("\nAll Raft nodes stopped.");
        }
    }

    // ---------------------------------------------------------------- helpers

    /** Index of the single alive leader, skipping skipIndex; -1 if zero or several. */
    private static int findLeader(List<Node> nodes, int skipIndex) {
        int found = -1;
        for (int i = 0; i < nodes.size(); i++) {
            if (i == skipIndex || !nodes.get(i).isAlive()) {
                continue;
            }
            if (nodes.get(i).getRole() == Role.LEADER) {
                if (found != -1) {
                    System.out.println("WARNING: more than one leader!");
                    return -1;
                }
                found = i;
            }
        }
        return found;
    }

    /** Wait up to 2 s for a put to be acknowledged, instead of hanging forever. */
    private static String waitFor(CompletableFuture<Boolean> future) throws Exception {
        try {
            return String.valueOf(future.get(2, TimeUnit.SECONDS));
        } catch (TimeoutException e) {
            return "TIMEOUT (not committed within 2 s)";
        }
    }

    private static void printNodes(List<Node> nodes) {
        for (Node node : nodes) {
            System.out.println("Node " + node.getNodeId()
                    + " | Role: " + node.getRole()
                    + " | Term: " + node.getCurrentTerm()
                    + (node.isAlive() ? "" : " | DEAD"));
        }
    }

    private static void printValues(List<Node> nodes, String key) {
        for (Node node : nodes) {
            System.out.println("Node " + node.getNodeId() + " | " + key + " = " + node.get(key)
                    + (node.isAlive() ? "" : " | DEAD"));
        }
    }
}
    //     List<Integer> temp = new ArrayList<>();
    //     Node node = new Node(0, temp, null);
    //     node.tempLeader();
    //     CompletableFuture<Boolean> check =  node.submitPut("x", "1");
    //     System.out.println("x" + check.join());
    //    check=  node.submitPut("y", "2");
    //     System.out.println("x" + check.join());
    //     check = node.submitPut("x", "3");
    //     System.out.println("x" + check.join());
    //     check = node.submitPut("z", "4");
    //     System.out.println("x" + check.join());
    //     System.out.println(node.get("x"));
    //     System.out.println(node.get("y"));
    //     System.out.println(node.get("z"));



    //javac -d out src/raft/*.java 
    //java -cp out raft.Main  