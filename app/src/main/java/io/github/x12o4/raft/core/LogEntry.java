package io.github.x12o4.raft.core;

public record LogEntry(int term, String command) {

}
