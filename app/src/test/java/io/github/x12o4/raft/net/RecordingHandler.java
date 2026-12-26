package io.github.x12o4.raft.net;

import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.ClientRequest;
import io.github.x12o4.raft.rpc.ClientResponse;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

final class RecordingHandler implements RaftHandler {
    final BlockingQueue<ReceivedResponse> responses = new LinkedBlockingQueue<>();

    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        return null;
    }

    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        return null;
    }

    @Override
    public ClientResponse handleClientRequest(ClientRequest request) {
        return null;
    }

    @Override
    public void handleRequestVoteResponse(RequestVoteResponse response, String peerId) {
        responses.add(new ReceivedResponse(response, peerId));
    }

    @Override
    public void handleAppendEntriesResponse(AppendEntriesResponse response, String peerId) {
        responses.add(new ReceivedResponse(response, peerId));
    }

    record ReceivedResponse(Object response, String peerId) {
    }
}
