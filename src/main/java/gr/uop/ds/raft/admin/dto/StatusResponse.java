package gr.uop.ds.raft.admin.dto;

import java.util.List;

import gr.uop.ds.raft.NodeStatus;

 /** GET /status: the snapshot of the node plus what only the adapter knows. */
// delayMs: the FAULT delay of this node, 0 = none. The dashboard slows the dots of its lines by as much
// cutOff: the peers on the other side of a partition, empty = none. The dashboard shows only our side
public record StatusResponse(long startedAt, NodeStatus status, String faults, long delayMs, List<String> cutOff) { }
