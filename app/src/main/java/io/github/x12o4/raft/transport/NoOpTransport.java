package io.github.x12o4.raft.transport;

import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.RequestVoteRequest;

public class NoOpTransport implements Transport {
    @Override
    public void sendRequestVote(String peerId, RequestVoteRequest request) {
    }

    @Override
    public void sendAppendEntries(String peerId, AppendEntriesRequest request) {
    }
}
