package gr.uop.ds.raft.admin.dto;

/** POST /command body: one command as text (PUT, GET, DEL or INCR). */
public record CommandRequest(String command) {

}
