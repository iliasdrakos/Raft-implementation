package gr.uop.ds.raft;

import gr.uop.ds.raft.proto.AppendRequest;
import gr.uop.ds.raft.proto.AppendResponse;
import gr.uop.ds.raft.proto.CommandRequest;
import gr.uop.ds.raft.proto.CommandResponse;
import gr.uop.ds.raft.proto.RaftServiceGrpc;
import gr.uop.ds.raft.proto.VoteRequest;
import gr.uop.ds.raft.proto.VoteResponse;
import io.grpc.stub.StreamObserver;


/**
 * The gRPC side of a Raft node: receives the two Raft RPCs from the other nodes
 * and forwards them to RaftNode, which holds all the logic and the state.
 */
public class RaftServiceImpl extends RaftServiceGrpc.RaftServiceImplBase {
    private final RaftNode node;
    public RaftServiceImpl(RaftNode node) { this.node = node; }

    /**
     * Called by gRPC when a candidate asks for our vote.
     * We must always answer exactly once (onNext + onCompleted) otherwise the candidate
     * waits until its deadline and counts it as a failed call.
     */
    @Override
    public void requestVote(VoteRequest req, StreamObserver<VoteResponse> out) {
        answer(out, () -> node.onRequestVote(req), "RequestVote");
    }

    /**
     * Called by gRPC when a leader sends a heartbeat or log entries.
     * Like requestVote, we must always answer, even with success = false, because the
     * response carries our term.
     */
    @Override
    public void appendEntries(AppendRequest req, StreamObserver<AppendResponse> out) {
        answer(out, () -> node.onAppendEntries(req), "AppendEntries");
    }

    /**    
     * Called by gRPC when a follower forwards a client command to us. 
     * If we are the leader we append it; otherwise we answer "not the leader"
     */
    @Override
    public void clientCommand(CommandRequest req, StreamObserver<CommandResponse> out) {
        answer(out, () -> node.submit(req.getCommand(), req.getClientId(), req.getSeq()), "ClientCommand");
    }

    // runs one RPC handler; if it throws, print the real cause instead of letting gRPC answer a bare UNKNOWN
    private <T> void answer(StreamObserver<T> out, java.util.function.Supplier<T> handler, String rpc) {
        try {
            out.onNext(handler.get());
            out.onCompleted();
        } catch (Throwable t) {
            System.err.println("[" + node.getNodeId() + "] " + rpc + " handler failed: " + t);
            t.printStackTrace();
            out.onError(io.grpc.Status.INTERNAL.withDescription(t.toString()).asRuntimeException());
        }
    }

    /**    
     * Called by gRPC when another node asks if we WOULD vote for it (Pre-Vote), 
     * so that a node that was cut off cannot disrupt the cluster when it comes back.
     */
    @Override 
    public void preVote(VoteRequest req, StreamObserver<VoteResponse> out) {
        answer(out, () -> node.onPreVote(req), "PreVote");
    }
}
