package io.github.x12o4.raft.rpc;

public record ClientRequest(String command) {
    public static final int MAX_COMMAND_CHARS = 16_000;

    public ClientRequest {
        if (command == null || command.length() > MAX_COMMAND_CHARS) {
            throw new IllegalArgumentException("command cannot be null or blank");
        }
    }
}
