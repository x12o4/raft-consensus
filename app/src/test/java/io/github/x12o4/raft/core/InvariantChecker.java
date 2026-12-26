package io.github.x12o4.raft.core;

import io.github.x12o4.raft.transport.InMemoryNetwork;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

final class InvariantChecker {
    void check(InMemoryNetwork network, int step) {
        try {
            check(network);
        } catch (AssertionError failure) {
            throw new AssertionError(
                    "invariant failed at simulation step " + step + ": " + failure.getMessage(),
                    failure);
        }
    }

    void check(InMemoryNetwork network) {
        Map<Integer, String> termToLeader = new HashMap<>();
        for (RaftNode leader : network.leaders()) {
            String previousLeader = termToLeader.putIfAbsent(
                    leader.getCurrentTerm(), leader.getNodeId());
            if (previousLeader != null && !previousLeader.equals(leader.getNodeId())) {
                throw new AssertionError(
                        "term " + leader.getCurrentTerm() + " has leaders "
                                + previousLeader + " and " + leader.getNodeId());
            }
        }

        List<RaftNode> nodes = new ArrayList<>();
        for (String nodeId : network.nodeIds()) {
            RaftNode node = network.node(nodeId);
            if (node != null) {
                nodes.add(node);
            }
        }

        Map<Integer, LogEntry> committedEntries = new HashMap<>();
        for (int i = 0; i < nodes.size(); i++) {
            RaftNode node = nodes.get(i);
            List<LogEntry> nodeLog = node.logEntries();
            for (int index = 1; index <= node.getCommitIndex(); index++) {
                if (index > nodeLog.size()) {
                    throw new AssertionError(
                            node.getNodeId() + " committed missing log entry " + index);
                }
                LogEntry entry = nodeLog.get(index - 1);
                LogEntry previousEntry = committedEntries.putIfAbsent(index, entry);
                if (previousEntry != null && !previousEntry.equals(entry)) {
                    throw new AssertionError(
                            "committed entry " + index + " differs on " + node.getNodeId());
                }
            }

            for (int j = i + 1; j < nodes.size(); j++) {
                RaftNode other = nodes.get(j);
                List<LogEntry> otherLog = other.logEntries();
                int sharedLogLength = Math.min(nodeLog.size(), otherLog.size());
                boolean matchingPrefix = true;
                for (int index = 0; index < sharedLogLength; index++) {
                    LogEntry entry = nodeLog.get(index);
                    LogEntry otherEntry = otherLog.get(index);
                    if (entry.term() == otherEntry.term() && !matchingPrefix) {
                        throw new AssertionError(
                                "log matching violated between " + node.getNodeId()
                                        + " and " + other.getNodeId()
                                        + " before index " + (index + 1));
                    }
                    if (!entry.equals(otherEntry)) {
                        matchingPrefix = false;
                    }
                }

                int sharedAppliedLength = Math.min(node.applied.size(), other.applied.size());
                for (int index = 0; index < sharedAppliedLength; index++) {
                    if (!Objects.equals(node.applied.get(index), other.applied.get(index))) {
                        throw new AssertionError(
                                "state machine safety violated between " + node.getNodeId()
                                        + " and " + other.getNodeId()
                                        + " at applied index " + (index + 1));
                    }
                }
            }
        }
    }
}
