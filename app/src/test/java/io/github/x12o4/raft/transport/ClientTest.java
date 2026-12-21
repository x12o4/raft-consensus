package io.github.x12o4.raft.transport;

import io.github.x12o4.raft.core.RaftNode;
import io.github.x12o4.raft.kv.KeyValueStore;
import io.github.x12o4.raft.storage.InMemoryStorage;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClientTest {

    @Test
    void clientStartingAtFollowerRetriesToElectedLeader() throws Exception {
        TestCluster cluster = newCluster();
        electAbc(cluster.network());

        assertEquals("OK", new Client(cluster.network()).execute("SET x 1", "def"));
        assertEquals("1", cluster.stores().get("abc").apply("GET x"));
    }

    @Test
    void clientStartingBeforeElectionWaitsUntilLeaderIsAvailable() throws Exception {
        TestCluster cluster = newCluster();
        assertTrue(cluster.network().leaders().isEmpty());

        assertEquals("OK", new Client(cluster.network()).execute("SET x 1", "def"));

        RaftNode leader = cluster.network().leaders().get(0);
        assertEquals("1", cluster.stores().get(leader.getNodeId()).apply("GET x"));
    }

    private static TestCluster newCluster() {
        InMemoryNetwork network = new InMemoryNetwork();
        KeyValueStore abcStore = new KeyValueStore();
        KeyValueStore defStore = new KeyValueStore();
        KeyValueStore ghiStore = new KeyValueStore();
        RaftNode abc = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"),
                () -> 100, new InMemoryStorage(), abcStore);
        RaftNode def = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"),
                () -> 150, new InMemoryStorage(), defStore);
        RaftNode ghi = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"),
                () -> 200, new InMemoryStorage(), ghiStore);
        network.register(abc);
        network.register(def);
        network.register(ghi);
        return new TestCluster(network, Map.of(
                "abc", abcStore,
                "def", defStore,
                "ghi", ghiStore));
    }

    private static void electAbc(InMemoryNetwork network) {
        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) {
            network.step();
        }
        assertEquals(1, network.leaders().size());
        assertEquals("abc", network.leaders().get(0).getNodeId());
    }

    private record TestCluster(InMemoryNetwork network, Map<String, KeyValueStore> stores) {}
}
