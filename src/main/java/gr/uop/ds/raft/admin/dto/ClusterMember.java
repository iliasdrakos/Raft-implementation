package gr.uop.ds.raft.admin.dto;

/** One node as the dashboard needs it: its name and the base URL of its HTTP API. */
public record ClusterMember(String id, String url) { }
