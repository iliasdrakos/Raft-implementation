package gr.uop.ds.raft.admin.dto;

/** POST /command request: the command field is just a string of the command we want to sent to raft (GET,PUT,DEL). */
public record CommandRequest(String command) {

}
