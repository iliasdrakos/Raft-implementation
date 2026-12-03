package gr.uop.ds.raft;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The members of the cluster, read once at startup. Every node AND the client must get the same list.
 *   -Draft.cluster=node1=localhost:50051,node2=localhost:50052,...   any hosts (e.g. Docker service names)
 *   -Draft.nodes=5      shortcut: node1..node5 on localhost, ports 50051..50055
 */
public final class ClusterConfig {

    private ClusterConfig() { }

    /** id -> "host:port", in a fixed order (node1, node2, ...). */
    public static Map<String, String> load() {
        Map<String, String> cluster = new LinkedHashMap<>();
        String spec = System.getProperty("raft.cluster");
        if (spec != null && !spec.isBlank()) {
            for (String part : spec.split(",")) {
                String[] kv = part.trim().split("=", 2);
                if (kv.length != 2 || !kv[1].contains(":")) {
                    throw new IllegalArgumentException("bad -Draft.cluster entry \"" + part + "\", expected id=host:port");
                }
                cluster.put(kv[0].trim(), kv[1].trim());
            }
        } else {
            int n = Integer.getInteger("raft.nodes", 3);
            for (int i = 1; i <= n; i++) {
                cluster.put("node" + i, "localhost:" + (50050 + i));
            }
        }
        return cluster;
    }

    /** The port of one member: our own gRPC server listens on it. */
    public static int port(Map<String, String> cluster, String id) {
        String address = cluster.get(id);
        if (address == null) {
            throw new IllegalArgumentException(id + " is not in the cluster " + cluster.keySet());
        }
        return Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
    }
}