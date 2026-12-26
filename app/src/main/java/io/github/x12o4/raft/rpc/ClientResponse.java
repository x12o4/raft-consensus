package io.github.x12o4.raft.rpc;


public record ClientResponse(Status status, String result, String leaderHint) {
    public enum Status {
        OK, NOT_LEADER, ERROR
    }

    public ClientResponse {
        if (status == null) {
            throw new IllegalArgumentException("status cannot be null");
        }
        if (result == null) {
            result = "";
        }
    }
}
