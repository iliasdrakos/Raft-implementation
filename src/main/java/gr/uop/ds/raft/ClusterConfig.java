package gr.uop.ds.raft;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The members of the cluster, read once at startup. Every node AND the client must get the same list.
 *   -Draft.config=cluster.conf   one line per node: name host grpcPort httpPort (the normal way)
 *   -Draft.cluster=node1=localhost:50051,node2=localhost:50052,...   any hosts as Docker service names
 *   -Draft.nodes=5      shortcut: node1..node5 on localhost, ports 50051..50055
 */
public final class ClusterConfig {

    private ClusterConfig() { }

    /** One member of the cluster: one line of cluster.conf. */
    public record Member(String id, String host, int grpcPort, int httpPort) {
        public String grpcTarget() { return host + ":" + grpcPort; }   // what gRPC needs to connect
    }

    /**
     * The members, in the order of the file.
     *  -Draft.config=cluster.conf   read the file
     *  otherwise: -Draft.cluster / -Draft.nodes as before, with httpPort = 8080 + (grpcPort - 50050)
     */
    public static List<Member> members() {
        String file = System.getProperty("raft.config");
        if (file == null || file.isBlank()) {
            // No file: the old rules, so the old way of starting nodes still works.
            List<Member> members = new ArrayList<>();
            for (Map.Entry<String, String> e : fromProperties().entrySet()) {
                String address = e.getValue();
                int colon = address.lastIndexOf(':');
                String host = address.substring(0, colon);
                int grpcPort = Integer.parseInt(address.substring(colon + 1));
                members.add(new Member(e.getKey(), host, grpcPort, 8080 + (grpcPort - 50050)));
            }
            return members;
        }

        List<String> lines;
        try {
            lines = Files.readAllLines(Path.of(file));
        } catch (IOException e) {
            // RaftClient calls load() from a static final field.
            throw new UncheckedIOException("cannot read cluster file " + file, e);
        }

        List<Member> members = new ArrayList<>();
        Set<String> ids = new HashSet<>();         // names already seen
        Set<String> endpoints = new HashSet<>();   // "host:port" already seen, gRPC AND HTTP ports
        for (int i = 0; i < lines.size(); i++) {
            int lineNo = i + 1;                    // humans count lines from 1
            String line = lines.get(i);

            int hash = line.indexOf('#');
            if (hash >= 0) line = line.substring(0, hash);   // drop the comment
            line = line.strip();
            if (line.isEmpty()) continue;                     // blank or comment-only line

            String[] parts = line.split("\\s+");
            if (parts.length != 4) {
                throw new IllegalArgumentException(file + ":" + lineNo
                        + ": expected \"name host grpcPort httpPort\", got \"" + lines.get(i) + "\"");
            }
            String id = parts[0];
            String host = parts[1];
            int grpcPort = parsePort(parts[2], file, lineNo);
            int httpPort = parsePort(parts[3], file, lineNo);
            if (!validHost(host, grpcPort)) {
                throw new IllegalArgumentException(file + ":" + lineNo + ": \"" + host
                        + "\" is not a valid host name, use only letters, digits, '-' and '.' (for example \""
                        + host.replace('_', '-') + "\")");
            }

            if (!ids.add(id)) {
                throw new IllegalArgumentException(file + ":" + lineNo + ": duplicate name \"" + id + "\"");
            }
            if (!endpoints.add(host + ":" + grpcPort)) {
                throw new IllegalArgumentException(file + ":" + lineNo + ": " + host + ":" + grpcPort + " is already used");
            }
            if (!endpoints.add(host + ":" + httpPort)) {
                throw new IllegalArgumentException(file + ":" + lineNo + ": " + host + ":" + httpPort + " is already used");
            }
            members.add(new Member(id, host, grpcPort, httpPort));
        }

        if (members.isEmpty()) {
            throw new IllegalArgumentException(file + ": no members");
        }
        return members;
    }

    /** The member with this name, or an error that lists the names of the cluster. */
    public static Member member(String id) {
        List<Member> all = members();
        for (Member m : all) {
            if (m.id().equals(id)) return m;
        }
        throw new IllegalArgumentException(id + " is not in the cluster " + all.stream().map(Member::id).toList());
    }

    /** A port number from the file, or an error that says which line is wrong. */
    private static int parsePort(String text, String file, int lineNo) {
        try {
            int port = Integer.parseInt(text);
            if (port < 1 || port > 65535) throw new NumberFormatException();
            return port;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(file + ":" + lineNo + ": \"" + text + "\" is not a port (1..65535)");
        }
    }

    /**
     * gRPC reads the host with java.net.URI and URI finds no host in a name like <name> <surname>
     * so without this check the other nodes stop at startup when they make a channel to it
     */
    private static boolean validHost(String host, int port) {
        try {
            return URI.create("//" + host + ":" + port).getHost() != null;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /** id -> "host:port", in a fixed order (node1, node2, ...). */
    public static Map<String, String> load() {
        Map<String, String> cluster = new LinkedHashMap<>();
        for (Member m : members()) {
            cluster.put(m.id(), m.grpcTarget());
        }
        return cluster;
    }

    /** The old rules, used when there is no -Draft.config. */
    private static Map<String, String> fromProperties() {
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