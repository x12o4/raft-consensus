package io.github.x12o4.raft.rpc;

public record AppendEntriesResponse(int term, boolean success, int matchIndex) {

}
