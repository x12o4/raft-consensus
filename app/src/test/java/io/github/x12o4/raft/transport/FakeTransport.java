package io.github.x12o4.raft.transport;

import java.util.ArrayList;
import java.util.List;

import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.RequestVoteRequest;

public class FakeTransport implements Transport {
    public record SentRequest(String peerId, RequestVoteRequest request) {}
    public record SentAppendEntries(String peerId, AppendEntriesRequest request) {}

    public final List<SentRequest> sentRequests = new ArrayList<>();
    public final List<SentAppendEntries> sentAppendEntries = new ArrayList<>();

    @Override
    public void sendRequestVote(String peerId, RequestVoteRequest request) {
        sentRequests.add(new SentRequest(peerId, request));
    }

    @Override
    public void sendAppendEntries(String peerId, AppendEntriesRequest request) {
        sentAppendEntries.add(new SentAppendEntries(peerId, request));
    }
}

