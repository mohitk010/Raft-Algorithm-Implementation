
package raft;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class Main {

    public static void main(String[] args) throws Exception {

        // STEP 1: Delete old persistence files
        try (DirectoryStream<Path> files =
                 Files.newDirectoryStream(Paths.get("."), "node-*.state*")) {

            for (Path file : files) {
                Files.deleteIfExists(file);
                System.out.println("Deleted: " + file);
            }
        }

        int[] nodeIds = {1, 2, 3};
        int[] ports = {5001, 5002, 5003};

        List<Node> nodes = new ArrayList<>();
        List<TcpTransport> transports = new ArrayList<>();

        try {

            // STEP 2: Create the three-node cluster
            for (int i = 0; i < nodeIds.length; i++) {

                int currentId = nodeIds[i];

                Map<Integer, InetSocketAddress> addresses = new HashMap<>();
                List<Integer> peerIds = new ArrayList<>();

                for (int j = 0; j < nodeIds.length; j++) {
                    if (i != j) {
                        addresses.put(
                            nodeIds[j],
                            new InetSocketAddress("localhost", ports[j])
                        );

                        peerIds.add(nodeIds[j]);
                    }
                }

                TcpTransport transport = new TcpTransport(addresses);
                Node node = new Node(currentId, peerIds, transport);

                transport.setNode(node);
                transport.startServer(ports[i]);

                nodes.add(node);
                transports.add(transport);

                System.out.println(
                    "Node " + currentId + " listening on port " + ports[i]
                );
            }

            // STEP 3: Start all nodes
            for (Node node : nodes) {
                node.start();
            }

            // STEP 4: Wait for initial election
            int leaderIndex = waitForSingleLeader(nodes, 8000);
            Node leader = nodes.get(leaderIndex);

            System.out.println(
                "\nInitial leader: Node " + leader.getNodeId()
            );

            // STEP 5: Find a follower
            int followerIndex = findFollowerIndex(nodes, leaderIndex);

            if (followerIndex == -1) {
                throw new IllegalStateException("Could not find a follower!");
            }

            Node follower = nodes.get(followerIndex);
            int followerId = follower.getNodeId();

            System.out.println(
                "Follower selected for crash: Node " + followerId
            );

            // STEP 6: Perform three PUTs
            System.out.println("\nWriting first three entries...");

            putAndCheck(leader, "a", "1");
            putAndCheck(leader, "b", "2");
            putAndCheck(leader, "c", "3");

            // STEP 7: Crash the follower
            System.out.println("\nCrashing Node " + followerId);

            follower.setAlive(false);
            follower.stop();
            transports.get(followerIndex).stopServer();

            // STEP 8: Perform two more PUTs while follower is offline
            System.out.println("\nWriting two more entries...");

            putAndCheck(leader, "d", "4");
            putAndCheck(leader, "e", "5");

            // STEP 9: Recreate the crashed follower
            System.out.println("\nRestarting Node " + followerId);

            Map<Integer, InetSocketAddress> newAddresses = new HashMap<>();
            List<Integer> newPeerIds = new ArrayList<>();

            for (int j = 0; j < nodeIds.length; j++) {
                if (nodeIds[j] != followerId) {

                    newAddresses.put(
                        nodeIds[j],
                        new InetSocketAddress("localhost", ports[j])
                    );

                    newPeerIds.add(nodeIds[j]);
                }
            }

            TcpTransport newTransport = new TcpTransport(newAddresses);

            Node restartedNode =
                new Node(followerId, newPeerIds, newTransport);

            newTransport.setNode(restartedNode);
            newTransport.startServer(ports[followerIndex]);

            // STEP 10: Verify restored term BEFORE start()
            int restoredTerm = restartedNode.getCurrentTerm();

            System.out.println(
                "Restored term immediately after construction: "
                    + restoredTerm
            );

            if (restoredTerm == 0) {
                throw new IllegalStateException(
                    "Persistence failed: term was not restored!"
                );
            }

            // Replace old references
            nodes.set(followerIndex, restartedNode);
            transports.set(followerIndex, newTransport);

            // STEP 11: Start recovered node
            restartedNode.start();

            System.out.println("Node " + followerId + " restarted.");

            // Allow it to catch up with the leader
            Thread.sleep(1000);

            // STEP 12: Verify all five entries
            System.out.println("\nChecking recovered node:");

            String[][] expected = {
                {"a", "1"},
                {"b", "2"},
                {"c", "3"},
                {"d", "4"},
                {"e", "5"}
            };

            for (String[] pair : expected) {

                String actual = restartedNode.get(pair[0]);

                System.out.println(pair[0] + " = " + actual);

                if (!Objects.equals(pair[1], actual)) {
                    throw new IllegalStateException(
                        "Recovery failed for key " + pair[0]
                            + ". Expected " + pair[1]
                            + ", got " + actual
                    );
                }
            }

            System.out.println("\nPERSISTENCE TEST PASSED!");

            // STEP 13: Test the client TCP protocol
            System.out.println("\n========== SOCKET TEST ==========");

            // Find the current leader again
            leaderIndex = waitForSingleLeader(nodes, 8000);
            leader = nodes.get(leaderIndex);

            System.out.println(
                "Socket test leader: Node " + leader.getNodeId()
            );

            // Find a follower
            int socketFollowerIndex =
                findFollowerIndex(nodes, leaderIndex);

            if (socketFollowerIndex == -1) {
                throw new IllegalStateException(
                    "Could not find a follower for socket test!"
                );
            }

            int expectedLeaderId = leader.getNodeId();

            // STEP 14: CLIENT_PUT to the leader
            System.out.println("\nTesting CLIENT_PUT on leader...");

            testClientPut(
                ports[leaderIndex],
                "socket-key",
                "socket-value",
                0
            );

            // STEP 15: CLIENT_GET from the leader
            System.out.println("\nTesting CLIENT_GET on leader...");

            testClientGet(
                ports[leaderIndex],
                "socket-key",
                0,
                true,
                "socket-value"
            );

            // STEP 16: CLIENT_GET from a follower
            System.out.println("\nTesting CLIENT_GET on follower...");

            testClientGet(
                ports[socketFollowerIndex],
                "socket-key",
                1,
                expectedLeaderId
            );

            System.out.println("\nSOCKET TEST PASSED!");

        } finally {

            // STEP 17: Shut down all nodes and transports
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

    // ============================================================
    // Helper methods
    // ============================================================

    private static int findLeaderIndex(List<Node> nodes) {

        int leaderIndex = -1;
        int leaderCount = 0;

        for (int i = 0; i < nodes.size(); i++) {

            Node node = nodes.get(i);

            if (node.isAlive() && node.getRole() == Role.LEADER) {
                leaderIndex = i;
                leaderCount++;
            }
        }

        return leaderCount == 1 ? leaderIndex : -1;
    }

    private static int findFollowerIndex(
            List<Node> nodes, int leaderIndex) {

        for (int i = 0; i < nodes.size(); i++) {

            if (i != leaderIndex &&
                nodes.get(i).isAlive() &&
                nodes.get(i).getRole() == Role.FOLLOWER) {

                return i;
            }
        }

        return -1;
    }

    private static int waitForSingleLeader(
            List<Node> nodes, int timeoutMs) throws Exception {

        long deadline = System.currentTimeMillis() + timeoutMs;

        while (System.currentTimeMillis() < deadline) {

            int leaderIndex = findLeaderIndex(nodes);

            if (leaderIndex != -1) {

                Thread.sleep(300);

                if (findLeaderIndex(nodes) == leaderIndex) {
                    return leaderIndex;
                }
            }

            Thread.sleep(50);
        }

        throw new IllegalStateException(
            "No stable leader elected within " + timeoutMs + " ms"
        );
    }

    private static void putAndCheck(
            Node leader, String key, String value) throws Exception {

        CompletableFuture<Boolean> result =
            leader.submitPut(key, value);

        boolean success = result.get(5, TimeUnit.SECONDS);

        if (!success) {
            throw new IllegalStateException(
                "PUT failed for key: " + key
            );
        }

        System.out.println(
            "PUT (" + key + ", " + value + ") successful"
        );
    }

    // ============================================================
    // CLIENT_PUT socket test
    // ============================================================

    private static void testClientPut(
            int port,
            String key,
            String value,
            int expectedStatus) throws Exception {

        try (Socket socket = new Socket("localhost", port)) {

            socket.setSoTimeout(3000);

            DataOutputStream out =
                new DataOutputStream(socket.getOutputStream());

            DataInputStream in =
                new DataInputStream(socket.getInputStream());

            // Send message type and PUT arguments
            out.writeInt(MessageType.CLIENT_PUT);
            out.writeUTF(key);
            out.writeUTF(value);
            out.flush();

            // Read response status
            int status = in.readInt();

            System.out.println(
                "CLIENT_PUT to port " + port
                    + " returned status: " + status
            );

            if (status != expectedStatus) {
                throw new IllegalStateException(
                    "Expected status " + expectedStatus
                        + " but received " + status
                );
            }

            if (status == 1) {
                int leaderId = in.readInt();

                System.out.println(
                    "Redirected to leader ID: " + leaderId
                );
            }

            if (status == 2) {
                throw new IllegalStateException(
                    "CLIENT_PUT returned FAILED"
                );
            }

            if (status == 0) {
                System.out.println("CLIENT_PUT successful.");
            }
        }
    }

    // ============================================================
    // CLIENT_GET socket test: leader
    // ============================================================

    private static void testClientGet(
            int port,
            String key,
            int expectedStatus,
            boolean expectedFound,
            String expectedValue) throws Exception {

        try (Socket socket = new Socket("localhost", port)) {

            socket.setSoTimeout(3000);

            DataOutputStream out =
                new DataOutputStream(socket.getOutputStream());

            DataInputStream in =
                new DataInputStream(socket.getInputStream());

            // Send CLIENT_GET request
            out.writeInt(MessageType.CLIENT_GET);
            out.writeUTF(key);
            out.flush();

            // Read status
            int status = in.readInt();

            System.out.println("CLIENT_GET status: " + status);

            if (status != expectedStatus) {
                throw new IllegalStateException(
                    "Expected status " + expectedStatus
                        + " but received " + status
                );
            }

            if (status == 2) {
                throw new IllegalStateException(
                    "CLIENT_GET returned FAILED"
                );
            }

            if (status == 0) {

                boolean found = in.readBoolean();

                System.out.println("Found: " + found);

                if (found != expectedFound) {
                    throw new IllegalStateException(
                        "Expected found=" + expectedFound
                            + " but received " + found
                    );
                }

                if (found) {

                    String value = in.readUTF();

                    System.out.println("Value: " + value);

                    if (!Objects.equals(expectedValue, value)) {
                        throw new IllegalStateException(
                            "Expected value " + expectedValue
                                + " but received " + value
                        );
                    }
                }

                System.out.println("Leader CLIENT_GET successful.");
            }
        }
    }

    // ============================================================
    // CLIENT_GET socket test: follower
    // ============================================================

    private static void testClientGet(
            int port,
            String key,
            int expectedStatus,
            int expectedLeaderId) throws Exception {

        try (Socket socket = new Socket("localhost", port)) {

            socket.setSoTimeout(3000);

            DataOutputStream out =
                new DataOutputStream(socket.getOutputStream());

            DataInputStream in =
                new DataInputStream(socket.getInputStream());

            // Send CLIENT_GET request
            out.writeInt(MessageType.CLIENT_GET);
            out.writeUTF(key);
            out.flush();

            // Read status
            int status = in.readInt();

            System.out.println("CLIENT_GET status: " + status);

            if (status != expectedStatus) {
                throw new IllegalStateException(
                    "Expected status " + expectedStatus
                        + " but received " + status
                );
            }

            if (status == 1) {

                int leaderId = in.readInt();

                System.out.println(
                    "Follower redirected us to leader ID: " + leaderId
                );

                if (leaderId != expectedLeaderId) {
                    throw new IllegalStateException(
                        "Expected leader ID " + expectedLeaderId
                            + " but received " + leaderId
                    );
                }

                System.out.println("Follower CLIENT_GET successful.");

            } else {
                throw new IllegalStateException(
                    "Expected NOT_LEADER response from follower."
                );
            }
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