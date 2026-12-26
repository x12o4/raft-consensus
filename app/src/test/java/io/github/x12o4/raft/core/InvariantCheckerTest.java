package io.github.x12o4.raft.core;

import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.transport.InMemoryNetwork;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InvariantCheckerTest {

    private final InvariantChecker checker = new InvariantChecker();

    @Test
    void acceptsConsistentNodes() {
        TwoNodeCluster cluster = twoNodeCluster();
        commit(cluster.first(), "SET x 1");
        commit(cluster.second(), "SET x 1");

        assertDoesNotThrow(() -> checker.check(cluster.network()));
    }

    @Test
    void detectsTwoLeadersInOneTerm() {
        TwoNodeCluster cluster = twoNodeCluster();
        assertTrue(cluster.first().becomeCandidate());
        assertTrue(cluster.first().becomeLeader());
        assertTrue(cluster.second().becomeCandidate());
        assertTrue(cluster.second().becomeLeader());

        assertThrows(AssertionError.class, () -> checker.check(cluster.network()));
    }

    @Test
    void detectsDivergentEarlierEntries() {
        TwoNodeCluster cluster = twoNodeCluster();
        append(cluster.first(), List.of(
                new LogEntry(1, "SET x 1"),
                new LogEntry(2, "SET y 1")));
        append(cluster.second(), List.of(
                new LogEntry(1, "SET x 2"),
                new LogEntry(2, "SET y 1")));

        assertThrows(AssertionError.class, () -> checker.check(cluster.network()));
    }

    @Test
    void detectsDifferentCommittedEntries() {
        TwoNodeCluster cluster = twoNodeCluster();
        commit(cluster.first(), "SET x 1");
        commit(cluster.second(), "SET x 2");

        assertThrows(AssertionError.class, () -> checker.check(cluster.network()));
    }

    @Test
    void detectsDivergentAppliedPrefixes() {
        TwoNodeCluster cluster = twoNodeCluster();
        cluster.first().applied.add("SET x 1");
        cluster.second().applied.add("SET x 2");

        assertThrows(AssertionError.class, () -> checker.check(cluster.network()));
    }

    private static TwoNodeCluster twoNodeCluster() {
        InMemoryNetwork network = new InMemoryNetwork();
        RaftNode first = new RaftNode(
                "first", Set.of("second"), network.transportFor("first"), () -> 100);
        RaftNode second = new RaftNode(
                "second", Set.of("first"), network.transportFor("second"), () -> 100);
        network.register(first);
        network.register(second);
        return new TwoNodeCluster(network, first, second);
    }

    private static void commit(RaftNode node, String command) {
        node.handleAppendEntries(new AppendEntriesRequest(
                1, "leader", 0, 0, List.of(new LogEntry(1, command)), 1));
    }

    private static void append(RaftNode node, List<LogEntry> entries) {
        node.handleAppendEntries(new AppendEntriesRequest(2, "leader", 0, 0, entries, 0));
    }

    private record TwoNodeCluster(InMemoryNetwork network, RaftNode first, RaftNode second) {
    }
}
