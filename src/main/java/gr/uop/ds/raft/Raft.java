package gr.uop.ds.raft;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import gr.uop.ds.raft.admin.DashboardServer;
import gr.uop.ds.raft.proto.CommandResponse;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;


/**
 * Entry point of one Raft node.
 * Usage: {@code Raft <nodeId>}, where nodeId is a name from the cluster file
 * (-Draft.config=cluster.conf; without it -Draft.cluster or -Draft.nodes, see ClusterConfig).
 * It starts the gRPC server, then the node and the dashboard API, and reads commands
 * from the terminal (HELP prints them all):
 *   PUT key value      through the log; on a follower it is forwarded to the leader
 *   DEL key, INCR key  same as PUT
 *   GET key            linearizable read (ReadIndex, or through the log with -Draft.readIndex=false)
 *   LGET key           local read from this node's KvStore: fast, but may be stale
 *   STATUS, LOG        the state of this node / every entry of the log
 *   FAULT, CRASH       fault injection
 */
public class Raft {

    /**
     * The gRPC server starts BEFORE node.start(): as soon as our timers run we may send
     * or receive RPCs, so we must already be able to answer our peers.
     * @param args args[0] is the id of this node (default is "node1")
     */
    public static void main(String[] args) throws Exception {
        // The JVM remembers a failed name lookup for 10 s.
        // In Docker a restarted container is missing from DNS for a moment
        // It must run before the first lookup, because the JVM reads it once.
        java.security.Security.setProperty("networkaddress.cache.negative.ttl", "0");

        Map<String, String> cluster = ClusterConfig.load();        
        String nodeId = args.length > 0 ? args[0] : "node1";
        ClusterConfig.Member me = ClusterConfig.member(nodeId);   // our own line of cluster.conf
        int port = me.grpcPort();
        FaultInjector faults = new FaultInjector();
        RaftNode node = new RaftNode(nodeId, cluster,faults);
        Server server = ServerBuilder.forPort(port)
                .addService(ServerInterceptors.intercept(new RaftServiceImpl(node), faults))
                .build()
                .start();
        System.out.println("[" + nodeId + "] listening on port " + port);
        printHelp();
        node.start();
        if (Boolean.parseBoolean(System.getProperty("raft.http", "true"))) {   // -Draft.http=false: no dashboard API
            int httpPort = Integer.getInteger("raft.httpPort", me.httpPort()); // node1 -> 8081, node2 -> 8082, node3 -> 8083
            String httpAddress = System.getProperty("raft.httpAddress", "127.0.0.1");
            DashboardServer.start(httpPort,httpAddress, node, faults);
            System.out.println("[" + nodeId + "] dashboard API on http://" + httpAddress + ":" + httpPort + "/status");
        }
        // Temporary "client" to type commands in the leader's terminal, e.g. PUT x 5
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
        String line;
        String cliClientId = nodeId + "-cli-" + System.currentTimeMillis(); // one session per CLI run
        long cliSeq = 0;
        String lastCmd = null; // the last PUT/DEL/INCR, for RETRY
        while ((line = in.readLine()) != null) {
            line = line.trim();
            if (line.isEmpty()) continue;

            String[] parts = line.split("\\s+", 2);
            String arg = parts.length > 1 ? parts[1] : null;   // what comes after the command, or null

            switch (parts[0].toUpperCase()) {
                case "LGET" -> {
                    if (arg == null) {
                        System.out.println("usage: GET key");
                    } else {
                        String value = node.localGet(arg); // local read: fast, but may be stale
                        System.out.println("[" + nodeId + "] " + arg + " = " + (value == null ? "(not found)" : value));
                    }
                }
                case "GET" -> {
                    if (arg == null) {
                        System.out.println("usage: GET key");
                    } else {
                        cliSeq++;
                        lastCmd = "GET " + arg;
                        CommandResponse r = node.execute(lastCmd, cliClientId, cliSeq);   // now we have linearizable reads going through the log
                        printResult(nodeId, lastCmd + " [#" + cliSeq + "]", r);
                    }
                }
                case "PUT", "DEL", "INCR" -> {
                    cliSeq++;
                    lastCmd = line;
                    CommandResponse r = node.execute(line, cliClientId, cliSeq);   // PUT, DEL, INCR go through Raft
                    printResult(nodeId, line + " [#" + cliSeq + "]", r);
                }
                case "RETRY" -> {
                    if (lastCmd == null) {
                        System.out.println("nothing to retry");
                    } else {
                        // we have SAME clientId and SAME seq if it was already applied, we get the stored result
                        CommandResponse r = node.execute(lastCmd, cliClientId, cliSeq);
                        printResult(nodeId, "RETRY " + lastCmd + " [#" + cliSeq + "]", r);
                    }
                }
                case "STATUS" -> System.out.println(formatStatus(node.snapshot(), faults.describe()));
                case "LOG" -> System.out.println(node.logView());
                case "STATS" -> {
                    if ("reset".equalsIgnoreCase(arg)) {
                        node.resetStats();
                        System.out.println("[" + nodeId + "] stats reset");
                    } else {
                        System.out.println(node.statsReport());
                    }
                }
                case "VERBOSE" -> {
                    boolean on = arg == null || arg.equalsIgnoreCase("on");
                    node.setVerbose(on);
                    System.out.println("verbose " + (on ? "ON: empty heartbeats are shown" : "OFF"));
                }
                case "PREVOTE" -> {
                    if(arg != null && (arg.equalsIgnoreCase("on") || arg.equalsIgnoreCase("off"))) {
                        boolean on = arg.equalsIgnoreCase("on");
                        node.setPreVote(on);
                        System.out.println("[" + nodeId + "] pre-vote " + (on ? "ON" : "OFF"));
                    } else {
                        System.out.println("For the PREVOTE command you need to type ON|OFF");
                    }
                   
                    
                }
                case "FAULT" -> handleFault(nodeId, faults, arg);
                case "CRASH" -> Runtime.getRuntime().halt(1);
                case "BENCH" -> {
                    try {
                        int n = arg == null ? 100 : Integer.parseInt(arg.trim());
                        if (n < 1) throw new NumberFormatException();
                        runBench(node, n,false);
                    } catch (NumberFormatException e) {
                        System.out.println("usage: BENCH [n]   (n >= 1, default 100)");
                    }
                }
                case "BENCHGET" -> {
                    int n = 100;
                    try {
                        if (arg != null) n = Integer.parseInt(arg.trim());
                    } catch (NumberFormatException e) {
                        n = -1;
                    }
                    if (n < 1) {
                        System.out.println("usage: BENCHGET [iterations >= 1]");
                    } else {
                        runBench(node, n, true);
                    }
                }

                case "EVENTS" -> {
                    List<NodeLogger.Event> all = node.eventsAfter(0);
                    for (NodeLogger.Event e : all.subList(Math.max(0, all.size() - 20), all.size())) {
                        System.out.printf(" #%-4d %s T%-2d %-9s %-6s %s%n",
                                e.seq(), e.time(), e.term(), e.role(), e.kind(), e.message());
                    }
                }
                case "HELP" -> printHelp();
                default -> System.out.println("unknown command: " + parts[0] + " (type HELP)");

                
            }
        }
        server.awaitTermination();
    }

    // FAULT [isolate [seconds] | drop <percent> | delay <ms> | off]
    private static void handleFault(String nodeId, FaultInjector faults, String arg) {
        if (arg != null) {
            String[] f = arg.split("\\s+");   // e.g. ["drop", "30"]
            try {
                switch (f[0].toLowerCase()) {
                    case "isolate" -> {
                        if (f.length == 2) {
                            faults.isolateFor(Long.parseLong(f[1]));   // FAULT isolate 20
                        } else {
                            faults.isolate();                           // until FAULT off
                        }
                    }
                    case "off" -> faults.off();
                    case "drop" -> faults.drop(Integer.parseInt(f[1]));
                    case "delay" -> faults.delay(Long.parseLong(f[1]));
                    case "noreply" -> faults.dropReplies();   // FAULT noreply
                    case "partition" -> faults.partition(List.of(f[1].split(",")));   // FAULT partition sparti,korinthos
                    default -> System.out.println("usage: FAULT [isolate [seconds] | drop <percent> | delay <ms> | noreply | partition <peer,peer> | off]");
                }
            } catch (NumberFormatException | ArrayIndexOutOfBoundsException e) {
                System.out.println("usage: FAULT [isolate [seconds] | drop <percent> | delay <ms> | noreply | partition <peer,peer> | off]");
            }
        }
        System.out.println("[" + nodeId + "] faults: " + faults.describe());
    }

    /** sends n PUTs one after the other and prints the latency the client sees. */
    private static void runBench(RaftNode node, int n, boolean reads) {
        List<Long> all = new ArrayList<>();   // latency of every request in ms, failures included
        int ok = 0, unknown = 0, rejected = 0 , retries = 0;
        long start = System.nanoTime();       // a clock that never jumps, made for measuring durations
        String benchClientId = node.getNodeId() + "-bench-" + System.currentTimeMillis(); // one session per bench run
        int resolved = 0; // commands that got "unknown" first and then a real answer after a retry
        for (int i = 0; i < n; i++) {
            String cmd = reads ? "GET bench" + i : "PUT bench" + i + " " + i;
            long t0 = System.nanoTime();
            long seq = i + 1;            // a new number for every new command
            boolean sawUnknown = false;
            CommandResponse r;
            while (true) {
                r = node.execute(cmd, benchClientId, seq);   // a retry keeps the SAME seq: it can never apply twice
                if (r.getSuccess()) break;
                boolean unknownOutcome = r.getResult().startsWith("timeout") || r.getResult().startsWith("unknown outcome");
                if (unknownOutcome) sawUnknown = true;
                if ((System.nanoTime() - t0) / 1_000_000 > 5000) break;   // give up on THIS command after 5 s
                retries++;
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            if (r.getSuccess() && sawUnknown) resolved++;
            all.add((System.nanoTime() - t0) / 1_000_000);   // includes the waiting
            if (r.getSuccess()) {
                ok++;
            } else if (r.getResult().startsWith("timeout") || r.getResult().startsWith("unknown outcome")) {
                unknown++;
            } else {
                rejected++;   // gave up after 5 s
            }

        }
        double seconds = (System.nanoTime() - start) / 1e9;
        Collections.sort(all);
        double avg = all.stream().mapToLong(Long::longValue).average().orElse(0);
        System.out.printf("[%s] BENCH n=%d: ok=%d, unknown=%d, resolved=%d, retries=%d, rejected=%d in %.1f s, throughput=%.1f PUT/s%n",
                node.getNodeId(), n, ok, unknown, resolved, retries, rejected, seconds, ok / seconds);
        System.out.printf("        latency (ms): avg=%.1f  p50=%d  p95=%d  p99=%d  max=%d%n",
                avg, percentile(all, 0.50), percentile(all, 0.95), percentile(all, 0.99), all.get(all.size() - 1));
    }

    // the smallest value that at least q of the samples are below or equal to (q in (0,1])
    private static long percentile(List<Long> sorted, double q) {
        int rank = (int) Math.ceil(q * sorted.size());
        return sorted.get(Math.max(rank, 1) - 1);
    }

    private static void printResult(String nodeId, String what, CommandResponse r) {
        if (r.getSuccess()) {
            System.out.println("[" + nodeId + "] " + what + " -> " + r.getResult()
                    + " (committed at index " + r.getIndex() + " by leader " + r.getLeaderId() + ")");
        } else {
            System.out.println("[" + nodeId + "] " + what + " -> FAILED: " + r.getResult());
        }
    }

    /** The STATUS command: a small table with the whole state of this node. */
    private static String formatStatus(NodeStatus s, String faults) {
        boolean leader = s.role() == RaftNode.Role.LEADER;
        StringBuilder sb = new StringBuilder();
        sb.append("------------------- ").append(s.id()).append(" -------------------\n");
        sb.append(String.format(" role     : %-10s term     : %d%n", s.role(), s.term()));
        sb.append(String.format(" leader   : %-10s votedFor : %s%n",
                s.leader() == null ? "unknown" : s.leader(), s.votedFor() == null ? "none" : s.votedFor()));
        sb.append(String.format(" log      : %d entries (last %d/t%d)%n", s.lastLogIndex(), s.lastLogIndex(), s.lastLogTerm()));
        sb.append(String.format(" commit   : %-10d applied  : %d%n", s.commitIndex(), s.lastApplied()));
        sb.append(String.format(" kv store : %d keys%n", s.kvKeys()));
        sb.append(" faults   : ").append(faults).append('\n');
        sb.append(String.format(" switches : pre-vote=%s, check-quorum=%s, read-index=%s%n",
                s.preVoteEnabled(), s.checkQuorumEnabled(), s.readIndexEnabled()));
        if (s.leaderlessMs() > 0) {
            sb.append(String.format(" NO LEADER for %d ms%n", s.leaderlessMs()));
        }
        sb.append(" election : ").append(s.lastElection()).append('\n');
        sb.append(" peers    :\n");
        int w = s.peers().stream().mapToInt(p -> p.id().length()).max().orElse(7);   // the longest peer name
        for (NodeStatus.PeerStatus p : s.peers()) {
            String reach = p.up() == null ? "unknown" : (p.up() ? "up" : "DOWN");
            String heard = p.msSinceHeard() < 0 ? "never heard" : "heard " + p.msSinceHeard() + " ms ago";
            if (leader) {
                sb.append(String.format("   %-" + w + "s %-8s matchIndex=%-4d nextIndex=%-4d %s%n",
                        p.id(), reach, p.matchIndex(), p.nextIndex(), heard));
            } else {
                sb.append(String.format("   %-" + w + "s %-8s %s%n", p.id(), reach, heard));
            }
        }
        sb.append("------------------------------------------------");
        return sb.toString();
    }

    private static void printHelp() {
        System.out.println("""
                commands:
                PUT key value | DEL key | INCR key   through the log
                GET key                              linearizable read
                LGET key                             local read, may be stale
                RETRY                                the last command again, with the same seq
                STATUS | LOG | EVENTS | STATS [reset]
                BENCH [n] | BENCHGET [n]
                FAULT isolate [s] | drop N | delay MS | noreply | partition a,b,... | off
                CRASH
                PREVOTE on|off | VERBOSE on|off | HELP""");    
    }
}
