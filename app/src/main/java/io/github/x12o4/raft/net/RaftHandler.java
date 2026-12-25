package io.github.x12o4.raft.net;

import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;

public interface RaftHandler {
    
    RequestVoteResponse handleRequestVote(RequestVoteRequest request);
    AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request);

    
    void handleRequestVoteResponse(RequestVoteResponse response, String peerId);
    void handleAppendEntriesResponse(AppendEntriesResponse response, String peerId);
}
