package io.github.x12o4.raft.core;

public class NotLeaderException extends RuntimeException {
    private final String leaderHint; // can be null

    public NotLeaderException() {
        this(null);
    }

    public NotLeaderException(String leaderHint) {
        super("not the leader" + (leaderHint == null ? "" : ", try " + leaderHint));
        this.leaderHint = leaderHint;
    }

    public String getLeaderHint() {
        return leaderHint;
    }
}
