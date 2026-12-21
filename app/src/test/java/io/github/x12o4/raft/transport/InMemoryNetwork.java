package io.github.x12o4.raft.transport;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.github.x12o4.raft.core.RaftNode;
import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;
import io.github.x12o4.raft.core.Role;

public class InMemoryNetwork {
    private final Map<String, RaftNode> nodes = new LinkedHashMap<>(); // for fixed order
    private final Deque<Runnable> queue = new ArrayDeque<>(); // pending deliveries
    private final Set<String> disconnected = new HashSet<>();

    public Transport transportFor(String senderId) {
        return new Transport() {
            @Override
            public void sendRequestVote(String peerId, RequestVoteRequest request) {
                queue.add(() -> deliverRequestVote(senderId, peerId, request));
            }

            @Override
            public void sendAppendEntries(String peerId, AppendEntriesRequest request) {
                queue.add(() -> deliverAppendEntries(senderId, peerId, request));
            }
        };
    }

    private void deliverRequestVote(String senderId, String receiverId, RequestVoteRequest request) {
        if (disconnected.contains(senderId) || disconnected.contains(receiverId)) {
            return;
        }
        if (!nodes.containsKey(senderId) || !nodes.containsKey(receiverId)) {
            return;
        }

        RaftNode sender = nodes.get(senderId);
        RaftNode receiver = nodes.get(receiverId);

        RequestVoteResponse response = receiver.handleRequestVote(request);
        sender.handleRequestVoteResponse(response, receiverId);
    }

    private void deliverAppendEntries(String senderId, String receiverId, AppendEntriesRequest request) {
        if (disconnected.contains(senderId) || disconnected.contains(receiverId)) {
            return;
        }
        if (!nodes.containsKey(senderId) || !nodes.containsKey(receiverId)) {
            return;
        }

        RaftNode sender = nodes.get(senderId);
        RaftNode receiver = nodes.get(receiverId);

        AppendEntriesResponse response = receiver.handleAppendEntries(request);
        sender.handleAppendEntriesResponse(response, receiverId);
    }

    public void register(RaftNode node) {
        nodes.put(node.getNodeId(), node);
    }

    public void step() {
        for (RaftNode node : nodes.values()) {
            node.tick();
        }
        deliverAll();
    }

    public void deliverAll() {
        while (!queue.isEmpty()) {
            queue.removeFirst().run();
        }
    }

    public void disconnect(String nodeId) {
        disconnected.add(nodeId);
    }

    public void reconnect(String nodeId) {
        disconnected.remove(nodeId);
    }

    public RaftNode node(String nodeId) {
        return nodes.get(nodeId);
    }

    public List<RaftNode> leaders() {
        List<RaftNode> leaders = new ArrayList<>();
        for (RaftNode node : nodes.values()) {
            if (node.getCurrentRole() == Role.LEADER) {
                leaders.add(node);
            }
        }
        return leaders;
    }

    public void crash(String nodeId) {
        nodes.remove(nodeId);
    }

    List<String> nodeIds() {
        return new ArrayList<>(nodes.keySet());
    }

} 