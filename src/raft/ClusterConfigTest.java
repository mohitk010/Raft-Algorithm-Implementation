package raft;

public class ClusterConfigTest {

    public static void main(String[] args) throws Exception {

        ClusterConfig config =
            ClusterConfig.load("tempCluster.conf");

        System.out.println("All node IDs: " + config.allIds());

        System.out.println("Port of node 3: " + config.portOf(3));

        System.out.println("Peers of node 1: " + config.peersOf(1));

        System.out.println("Peer IDs of node 1: " + config.peerIdsOf(1));
    }
}