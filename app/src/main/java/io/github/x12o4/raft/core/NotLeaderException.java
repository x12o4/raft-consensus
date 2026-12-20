package io.github.x12o4.raft.core;

public class NotLeaderException extends RuntimeException {
    public NotLeaderException() {
        super("not the leader");
    }
}
