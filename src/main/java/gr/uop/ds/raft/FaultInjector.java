package gr.uop.ds.raft;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;

/**
 * Fault injection for experiments.
 * It sits between this node and the network as two gRPC interceptors:
 * every RPC that leaves this node or reaches it
 * passes through here and can be dropped or delayed.
 * Controlled from the terminal with the FAULT command.
 */
public class FaultInjector implements ClientInterceptor, ServerInterceptor {

    private volatile int dropPercent = 0;   // 100 = the node is isolated
    private volatile long delayMs = 0;
    private volatile boolean dropReplies = false; // our requests arrive, but every answer to us is lost
    // partition: we send nothing to these peers. The dashboard sets BOTH sides, so nothing crosses at all
    private final Set<String> cutOff = ConcurrentHashMap.newKeySet();

    // starts our delayed RPCs later, without blocking the thread that sends them
    private static final ScheduledExecutorService LATER = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "fault-delay");
        t.setDaemon(true);   // does not keep the program alive on CRASH or exit
        return t;
    });

    public void isolate() {
        dropPercent = 100;
        delayMs = 0;
    }

    public void drop(int percent) {
        dropPercent = Math.max(0, Math.min(100, percent));
    }

    public void delay(long ms) {
        delayMs = Math.max(0, ms);
    }

    public long delayMs() {
        return delayMs;
    }

    public void dropReplies() {
        off();
        dropReplies = true;
    }

    public void off() {
        dropPercent = 0;
        delayMs = 0;
        dropReplies = false;
        cutOff.clear();
    }

    /** Partition: from now on we send nothing to these peers. */
    public void partition(Collection<String> peers) {
        cutOff.clear();
        cutOff.addAll(peers);
    }

    public List<String> cutOff() {
        return List.copyOf(new TreeSet<>(cutOff));   // the same text on every poll
    }

    /**
     * The interceptor for the channel to ONE peer. It knows who is on the other end,
     * so it can apply the partition, and then the faults that apply to every peer.
     */
    public ClientInterceptor towards(String peer) {
        return new ClientInterceptor() {
            @Override
            public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                    MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
                if (cutOff.contains(peer)) {
                    return new DroppedCall<>("blocked by partition");   // never leaves this node
                }
                return FaultInjector.this.interceptCall(method, callOptions, next);
            }
        };
    }

    public String describe() {
        String others = describeOthers();
        if (cutOff.isEmpty()) return others;
        String part = "PARTITIONED: we send nothing to " + cutOff();
        return others.equals("no faults") ? part : others + "; " + part;   // ISOLATED stays first: the page checks it
    }

    private String describeOthers() {
        if (dropReplies) return "NO REPLIES: our RPCs reach the other nodes, but every answer to us is lost";
        if (dropPercent == 0 && delayMs == 0) return "no faults";
        if (dropPercent == 100) return "ISOLATED: every RPC to or from this node is dropped";
    
        if (dropPercent == 0) return "DELAYED: every RPC to or from this node waits " + delayMs + " ms";
        if (delayMs == 0) return "dropping " + dropPercent + "% of RPCs";
        return "dropping " + dropPercent + "% of RPCs, every other RPC to or from this node waits " + delayMs + " ms";
    }

    private boolean shouldDrop() {
        int p = dropPercent;
        return p >= 100 || (p > 0 && ThreadLocalRandom.current().nextInt(100) < p);
    }

    private void sleepDelay() {
        long d = delayMs;
        if (d > 0) {
            try {
                Thread.sleep(d);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // RPCs that LEAVE this node
    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
            MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
        if (dropReplies) {
            return new ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT>(next.newCall(method, callOptions)) {
                @Override
                public void start(ClientCall.Listener<RespT> responseListener, Metadata headers) {
                    // the request is really sent; we throw away whatever comes back
                    super.start(new ClientCall.Listener<RespT>() {
                        @Override
                        public void onClose(Status status, Metadata trailers) {
                            // DEADLINE_EXCEEDED, not UNAVAILABLE: the request DID arrive, so the outcome is unknown
                            responseListener.onClose(
                                    Status.DEADLINE_EXCEEDED.withDescription("reply dropped by fault injection"),
                                    new Metadata());
                        }
                    }, headers);
                }
            };
        }
        if (shouldDrop()) {
            return new DroppedCall<>("dropped by fault injection");
        }
        long d = delayMs;
        if (d > 0) {
            return new DelayedCall<>(next.newCall(method, callOptions), d);   // leaves d ms later
        }
        return next.newCall(method, callOptions);
    }

    // RPCs that REACH this node
    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        if (shouldDrop()) {
            call.close(Status.UNAVAILABLE.withDescription("dropped by fault injection"), new Metadata());
            return new ServerCall.Listener<ReqT>() { };
        }
        sleepDelay();
        return next.startCall(call, headers);
    }

    // a call that fails at once with UNAVAILABLE, as if the network had lost the message
    private static class DroppedCall<ReqT, RespT> extends ClientCall<ReqT, RespT> {
        private final String why;

        DroppedCall(String why) {
            this.why = why;
        }

        @Override
        public void start(Listener<RespT> responseListener, Metadata headers) {
            responseListener.onClose(Status.UNAVAILABLE.withDescription(why), new Metadata());
        }

        @Override
        public void request(int numMessages) { }

        @Override
        public void cancel(String message, Throwable cause) { }

        @Override
        public void halfClose() { }

        @Override
        public void sendMessage(ReqT message) { }
    }

    /**
     * A call that leaves d ms later. What the caller does before that (start, request,
     * sendMessage, halfClose) waits in a list and then runs in the same order.
     * The deadline of a gRPC call is an absolute time, so a delay longer than the deadline
     * ends the call with DEADLINE_EXCEEDED by itself, as on a slow network.
     */
    private static class DelayedCall<ReqT, RespT> extends ClientCall<ReqT, RespT> {
        private final ClientCall<ReqT, RespT> real;
        private final List<Runnable> waiting = new ArrayList<>();
        private boolean released = false;   // guarded by this

        DelayedCall(ClientCall<ReqT, RespT> real, long delayMs) {
            this.real = real;
            LATER.schedule(this::release, delayMs, TimeUnit.MILLISECONDS);
        }

        private synchronized void release() {
            released = true;
            for (Runnable r : waiting) r.run();
            waiting.clear();
        }

        // before the release: keep it for later. After: run it now
        private synchronized void later(Runnable r) {
            if (released) {
                r.run();
            } else {
                waiting.add(r);
            }
        }

        @Override
        public void start(Listener<RespT> responseListener, Metadata headers) {
            later(() -> real.start(responseListener, headers));
        }

        @Override
        public void request(int numMessages) {
            later(() -> real.request(numMessages));
        }

        @Override
        public void cancel(String message, Throwable cause) {
            later(() -> real.cancel(message, cause));
        }

        @Override
        public void halfClose() {
            later(real::halfClose);
        }

        @Override
        public void sendMessage(ReqT message) {
            later(() -> real.sendMessage(message));
        }
    }

    public void isolateFor(long seconds) {
        isolate();
        Thread timer = new Thread(() -> {
            try {
                Thread.sleep(seconds * 1000);
            } catch (InterruptedException e) {
                return;
            }
            off();
            System.out.println("[fault] isolation ended after " + seconds + " s");
        });
        timer.setDaemon(true);   // does not keep the program alive on CRASH or exit
        timer.start();
    }
}
