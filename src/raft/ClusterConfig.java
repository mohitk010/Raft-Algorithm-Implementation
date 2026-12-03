
package raft;

import java.util.Map;
import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.List;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.io.IOException;

public class ClusterConfig {

    // Preserves the order in which nodes appear in the config file
    private final Map<Integer, InetSocketAddress> clusterMap;

    // Private constructor: configs should be created through load()
    private ClusterConfig(Map<Integer, InetSocketAddress> clusterMap) {
        this.clusterMap = new LinkedHashMap<>(clusterMap);
    }

    public static ClusterConfig load(String path) throws IOException {

        List<String> lines = Files.readAllLines(Paths.get(path));

        Map<Integer, InetSocketAddress> clusterMap = new LinkedHashMap<>();

        for (int i = 0; i < lines.size(); i++) {

            int lineNumber = i + 1;

            String line = lines.get(i).trim();

            // Skip blank lines and comments
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }

            // Split using one or more whitespace characters
            String[] parts = line.split("\\s+");

            if (parts.length != 3) {
                throw new IOException(
                    "Invalid config at line " + lineNumber
                        + ": expected 3 fields (id, host, port)"
                );
            }

            try {

                int id = Integer.parseInt(parts[0]);
                String host = parts[1];
                int port = Integer.parseInt(parts[2]);

                // Check for duplicate node IDs
                if (clusterMap.containsKey(id)) {
                    throw new IOException(
                        "Duplicate node ID " + id
                            + " at line " + lineNumber
                    );
                }

                clusterMap.put(
                    id,
                    new InetSocketAddress(host, port)
                );

            } catch (NumberFormatException e) {

                throw new IOException(
                    "Invalid number at line " + lineNumber
                        + ": " + line,
                    e
                );
            }
        }

        // Make sure the config contains at least one node
        if (clusterMap.isEmpty()) {
            throw new IOException("Cluster configuration is empty!");
        }

        return new ClusterConfig(clusterMap);
    }

    // Return all node IDs in configuration order
    public List<Integer> allIds() {
        return new ArrayList<>(clusterMap.keySet());
    }

    // Return the address associated with a node ID
    public InetSocketAddress addressOf(int id) {

        InetSocketAddress address = clusterMap.get(id);

        if (address == null) {
            throw new IllegalArgumentException(
                "Unknown node ID: " + id
            );
        }

        return address;
    }

    // Return the port associated with a node ID
    public int portOf(int id) {
        return addressOf(id).getPort();
    }

    // Return all other nodes and their addresses
    public Map<Integer, InetSocketAddress> peersOf(int selfId) {

        Map<Integer, InetSocketAddress> peers =
            new LinkedHashMap<>(clusterMap);

        peers.remove(selfId);

        return peers;
    }

    // Return IDs of all other nodes
    public List<Integer> peerIdsOf(int selfId) {

        List<Integer> peerIds = allIds();

        peerIds.remove(Integer.valueOf(selfId));

        return peerIds;
    }
}
