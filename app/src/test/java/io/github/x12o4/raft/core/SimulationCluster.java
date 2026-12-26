package io.github.x12o4.raft.core;

import io.github.x12o4.raft.storage.InMemoryStorage;
import io.github.x12o4.raft.transport.InMemoryNetwork;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

final class SimulationCluster {
    private static final List<String> NODE_IDS = List.of("node-a", "node-b", "node-c");

    private final InMemoryNetwork network;
    private final Map<String, InMemoryStorage> storage = new HashMap<>();
    private final Map<String, Random> electionRandoms = new HashMap<>();
    private final Set<String> disconnected = new HashSet<>();
    private int commandCounter;

    SimulationCluster(long seed) {
        network = new InMemoryNetwork(seed);
        for (int index = 0; index < NODE_IDS.size(); index++) {
            String nodeId = NODE_IDS.get(index);
            storage.put(nodeId, new InMemoryStorage());
            electionRandoms.put(nodeId, new Random(seed + index));
            network.register(createNode(nodeId));
        }
    }

    InMemoryNetwork network() {
        return network;
    }

    List<String> runningNodeIds() {
        return network.nodeIds().stream().sorted().toList();
    }

    List<String> crashedNodeIds() {
        return NODE_IDS.stream()
                .filter(nodeId -> network.node(nodeId) == null)
                .sorted()
                .toList();
    }

    List<String> connectedNodeIds() {
        return runningNodeIds().stream()
                .filter(nodeId -> !disconnected.contains(nodeId))
                .toList();
    }

    List<String> disconnectedNodeIds() {
        return disconnected.stream().sorted().toList();
    }

    List<RaftNode> runningNodes() {
        return runningNodeIds().stream().map(network::node).toList();
    }

    void crash(String nodeId) {
        network.crash(nodeId);
        disconnected.remove(nodeId);
        network.reconnect(nodeId);
    }

    void restart(String nodeId) {
        network.register(createNode(nodeId));
    }

    void disconnect(String nodeId) {
        network.disconnect(nodeId);
        disconnected.add(nodeId);
    }

    void reconnect(String nodeId) {
        network.reconnect(nodeId);
        disconnected.remove(nodeId);
    }

    void injectFault(Random random) {
        double roll = random.nextDouble();

        if (roll < 0.01) {
            List<String> running = runningNodeIds();
            if (!running.isEmpty()) {
                crash(pick(random, running));
            }
        } else if (roll < 0.03) {
            List<String> crashed = crashedNodeIds();
            if (!crashed.isEmpty()) {
                restart(pick(random, crashed));
            }
        } else if (roll < 0.04) {
            List<String> connected = connectedNodeIds();
            if (!connected.isEmpty()) {
                disconnect(pick(random, connected));
            }
        } else if (roll < 0.07) {
            List<String> partitioned = disconnectedNodeIds();
            if (!partitioned.isEmpty()) {
                reconnect(pick(random, partitioned));
            }
        } else if (roll < 0.12) {
            List<RaftNode> leaders = new ArrayList<>(network.leaders());
            leaders.sort(Comparator.comparing(RaftNode::getNodeId));
            if (!leaders.isEmpty()) {
                leaders.get(0).propose("cmd-" + commandCounter++);
            }
        }
    }

    void heal() {
        network.setDropRate(0);
        network.setMaxDelay(0);
        for (String nodeId : crashedNodeIds()) {
            restart(nodeId);
        }
        for (String nodeId : disconnectedNodeIds()) {
            reconnect(nodeId);
        }
    }

    boolean hasSingleLeaderAndEqualTerms() {
        List<RaftNode> nodes = runningNodes();
        if (nodes.size() != NODE_IDS.size() || network.leaders().size() != 1) {
            return false;
        }
        int term = nodes.get(0).getCurrentTerm();
        return nodes.stream().allMatch(node -> node.getCurrentTerm() == term);
    }

    boolean committedEverywhereWithEqualLogs(int index) {
        List<RaftNode> nodes = runningNodes();
        if (nodes.size() != NODE_IDS.size()
                || nodes.stream().anyMatch(node -> node.getCommitIndex() < index)) {
            return false;
        }
        List<LogEntry> log = nodes.get(0).logEntries();
        return nodes.stream().allMatch(node -> node.logEntries().equals(log));
    }

    String fingerprint() {
        StringBuilder result = new StringBuilder();
        for (RaftNode node : runningNodes()) {
            result.append(node.getNodeId())
                    .append(':')
                    .append(node.getCommitIndex())
                    .append(':')
                    .append(node.logEntries())
                    .append('\n');
        }
        return result.toString();
    }

    String diagnosticState() {
        StringBuilder result = new StringBuilder();
        for (String nodeId : NODE_IDS) {
            RaftNode node = network.node(nodeId);
            result.append(nodeId).append('=');
            if (node == null) {
                result.append("crashed");
            } else {
                result.append(node.getCurrentRole())
                        .append("/term=").append(node.getCurrentTerm())
                        .append("/commit=").append(node.getCommitIndex())
                        .append("/lastIndex=").append(node.lastLogIndex());
                List<LogEntry> entries = node.logEntries();
                if (!entries.isEmpty()) {
                    result.append("/lastEntry=").append(entries.get(entries.size() - 1));
                }
            }
            result.append(';');
        }
        return result.toString();
    }

    private RaftNode createNode(String nodeId) {
        Set<String> peers = new LinkedHashSet<>(NODE_IDS);
        peers.remove(nodeId);
        Random electionRandom = electionRandoms.get(nodeId);
        return new RaftNode(
                nodeId,
                peers,
                network.transportFor(nodeId),
                () -> 100 + electionRandom.nextInt(100),
                storage.get(nodeId));
    }

    private static String pick(Random random, List<String> sortedIds) {
        return sortedIds.get(random.nextInt(sortedIds.size()));
    }
}
