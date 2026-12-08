package gr.uop.ds.raft.admin.dto;

import java.util.List;

/** POST /fault body, value is an Integer, so a missing value is null and not 0. */
// peers: only for network partition, the nodes of the OTHER side
public record FaultRequest(String type, Integer value, List<String> peers) {}
