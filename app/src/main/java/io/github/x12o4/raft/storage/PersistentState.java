package io.github.x12o4.raft.storage;
import io.github.x12o4.raft.core.LogEntry;
import java.util.List;

public record PersistentState(int currentTerm, String votedFor, List<LogEntry> log) {}
