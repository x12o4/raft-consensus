package io.github.x12o4.raft.net;

import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.transport.Transport;

import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;

public final class TcpTransport implements Transport, AutoCloseable {

    private final Map<String, PeerConnection> connections = new HashMap<>();

    public TcpTransport(Map<String, InetSocketAddress> peers, RaftHandler handler) {
        for (var peer : peers.entrySet()) {
            connections.put(peer.getKey(), new PeerConnection(peer.getKey(), peer.getValue(), handler));
        }
    }

    @Override
    public void sendRequestVote(String peerId, RequestVoteRequest request) {
        var connection = connections.get(peerId);
        if (connection != null) {
            connection.send(request);
        }
    }

    @Override
    public void sendAppendEntries(String peerId, AppendEntriesRequest request) {
        var connection = connections.get(peerId);
        if (connection != null) {
            connection.send(request);
        }
    }

    @Override
    public void close() {
        for (var connection : connections.values()) {
            connection.close();
        }
    }
}
