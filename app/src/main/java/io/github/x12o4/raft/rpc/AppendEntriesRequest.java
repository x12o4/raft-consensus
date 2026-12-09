package io.github.x12o4.raft.rpc;
import io.github.x12o4.raft.core.LogEntry;
import java.util.List;

public record AppendEntriesRequest(int term, String leaderId, int prevLogIndex, int prevLogTerm, List<LogEntry> entries, int leaderCommit) {
}
