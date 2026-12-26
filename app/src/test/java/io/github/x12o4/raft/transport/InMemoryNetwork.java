package io.github.x12o4.raft.transport;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;

import io.github.x12o4.raft.core.RaftNode;
import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;
import io.github.x12o4.raft.core.Role;

public class InMemoryNetwork {
    private static final long DEFAULT_SEED = 0L;

    private final Map<String, RaftNode> nodes = new LinkedHashMap<>(); // for fixed order
    private final PriorityQueue<ScheduledDelivery> queue = new PriorityQueue<>(
            Comparator.comparingLong(ScheduledDelivery::step)
                    .thenComparingLong(ScheduledDelivery::sequence));
    private final Set<String> disconnected = new HashSet<>();
    private final Random random;
    private double dropRate;
    private int maxDelaySteps;
    private long step;
    private long nextSequence;

    public InMemoryNetwork() {
        this(DEFAULT_SEED);
    }

    public InMemoryNetwork(long seed) {
        random = new Random(seed);
    }

    public Transport transportFor(String senderId) {
        return new Transport() {
            @Override
            public void sendRequestVote(String peerId, RequestVoteRequest request) {
                enqueue(() -> deliverRequestVote(senderId, peerId, request));
            }

            @Override
            public void sendAppendEntries(String peerId, AppendEntriesRequest request) {
                enqueue(() -> deliverAppendEntries(senderId, peerId, request));
            }
        };
    }

    public void setDropRate(double rate) {
        validateRate(rate, "drop rate");
        dropRate = rate;
    }

    public void setMaxDelay(int steps) {
        if (steps < 0) {
            throw new IllegalArgumentException("max delay must be non-negative");
        }
        maxDelaySteps = steps;
    }

    private static void validateRate(double rate, String name) {
        if (!Double.isFinite(rate) || rate < 0 || rate > 1) {
            throw new IllegalArgumentException(name + " must be between 0 and 1");
        }
    }

    private void enqueue(Runnable delivery) {
        if (dropRate > 0 && random.nextDouble() < dropRate) {
            return;
        }
        schedule(delivery);
    }

    private void schedule(Runnable delivery) {
        long delay = maxDelaySteps == 0
                ? 0
                : random.nextLong((long) maxDelaySteps + 1);
        queue.add(new ScheduledDelivery(step + delay, nextSequence++, delivery));
    }

    private void deliverRequestVote(String senderId, String receiverId, RequestVoteRequest request) {
        if (disconnected.contains(senderId) || disconnected.contains(receiverId)) {
            return;
        }
        if (!nodes.containsKey(senderId) || !nodes.containsKey(receiverId)) {
            return;
        }

        RaftNode receiver = nodes.get(receiverId);

        RequestVoteResponse response = receiver.handleRequestVote(request);
        enqueue(() -> deliverRequestVoteResponse(senderId, receiverId, response));
    }

    private void deliverRequestVoteResponse(
            String senderId, String receiverId, RequestVoteResponse response) {
        if (disconnected.contains(senderId) || disconnected.contains(receiverId)) {
            return;
        }
        if (!nodes.containsKey(senderId) || !nodes.containsKey(receiverId)) {
            return;
        }
        nodes.get(senderId).handleRequestVoteResponse(response, receiverId);
    }

    private void deliverAppendEntries(String senderId, String receiverId, AppendEntriesRequest request) {
        if (disconnected.contains(senderId) || disconnected.contains(receiverId)) {
            return;
        }
        if (!nodes.containsKey(senderId) || !nodes.containsKey(receiverId)) {
            return;
        }

        RaftNode receiver = nodes.get(receiverId);

        AppendEntriesResponse response = receiver.handleAppendEntries(request);
        enqueue(() -> deliverAppendEntriesResponse(senderId, receiverId, response));
    }

    private void deliverAppendEntriesResponse(
            String senderId, String receiverId, AppendEntriesResponse response) {
        if (disconnected.contains(senderId) || disconnected.contains(receiverId)) {
            return;
        }
        if (!nodes.containsKey(senderId) || !nodes.containsKey(receiverId)) {
            return;
        }
        nodes.get(senderId).handleAppendEntriesResponse(response, receiverId);
    }

    public void register(RaftNode node) {
        nodes.put(node.getNodeId(), node);
    }

    public void step() {
        step++;
        for (RaftNode node : nodes.values()) {
            node.tick();
        }
        deliverAll();
    }

    public void deliverAll() {
        while (!queue.isEmpty() && queue.peek().step() <= step) {
            queue.remove().delivery().run();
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

    public List<String> nodeIds() {
        return new ArrayList<>(nodes.keySet());
    }

    private record ScheduledDelivery(long step, long sequence, Runnable delivery) {
    }
} 