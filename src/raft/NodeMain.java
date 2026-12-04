package raft;

import java.io.IOException;
import java.util.Map;
import java.net.InetSocketAddress;

public class NodeMain {

    public static void main(String[] args) throws Exception {

        // 1. Check command-line arguments
        if (args.length != 2) {
            System.out.println(
                "Usage: java -cp out raft.NodeMain <nodeId> <configPath>"
            );
            return;
        }

        // 2. Parse node ID
        int nodeId;

        try {
            nodeId = Integer.parseInt(args[0]);
        } catch (NumberFormatException e) {
            System.err.println("Invalid node ID: " + args[0]);
            return;
        }

        // 3. Load configuration
        ClusterConfig config;

        try {
            config = ClusterConfig.load(args[1]);
        } catch (IOException e) {
            System.err.println("Failed to load cluster configuration: "
                    + e.getMessage());
            return;
        }

        // Validate that this node exists in the configuration.
        // portOf() throws IllegalArgumentException for an unknown ID.
        int port;

        try {
            port = config.portOf(nodeId);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            return;
        }

        // 4. Create transport and node
        Map<Integer, InetSocketAddress> peerAddresses =
                config.peersOf(nodeId);

        TcpTransport transport = new TcpTransport(peerAddresses);

        EventLog.init(nodeId);

        Node node = new Node(
                nodeId,
                config.peerIdsOf(nodeId),
                transport
        );

        // 5. Connect transport and node, then start them
        transport.setNode(node);
        transport.startServer(port);
        node.start();

        System.out.println(
                "Node " + nodeId + " started on port " + port
        );

        // 6. Keep the process alive and print status every second
        while (true) {
            System.out.println(
                    "Node " + nodeId
                    + " | Role: " + node.getRole()
                    + " | Term: " + node.getCurrentTerm()
                    + " | Leader: " + node.getLeaderId()
            );

            Thread.sleep(1000);
        }
    }
}