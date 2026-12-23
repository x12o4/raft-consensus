package io.github.x12o4.raft.transport;

import io.github.x12o4.raft.core.RaftNode;
import io.github.x12o4.raft.core.StateMachine;
import io.github.x12o4.raft.kv.KeyValueStore;
import io.github.x12o4.raft.storage.InMemoryStorage;
import io.github.x12o4.raft.core.DeduplicatingStateMachine;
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

        assertEquals("OK", new Client(cluster.network(), "client-1").execute("SET x 1", "def"));
        assertEquals("1", cluster.stores().get("abc").apply("GET x"));
    }

    @Test
    void clientStartingBeforeElectionWaitsUntilLeaderIsAvailable() throws Exception {
        TestCluster cluster = newCluster();
        assertTrue(cluster.network().leaders().isEmpty());

        assertEquals("OK", new Client(cluster.network(), "client-1").execute("SET x 1", "def"));

        RaftNode leader = cluster.network().leaders().get(0);
        assertEquals("1", cluster.stores().get(leader.getNodeId()).apply("GET x"));
    }

    @Test
    void clientRetriesOnAnotherNodeAfterTimeoutAndAppliesOnce() throws Exception {
        

        int[] applies = new int[3];
        TestCluster cluster = newCluster(applies);
        InMemoryNetwork network = cluster.network();

        electAbc(network);
        network.disconnect("abc");            

    
        String result = new Client(network, "client-1").execute("SET x 1", "abc");
        assertEquals("OK", result);

        
        network.reconnect("abc");
        for (int i = 0; i < 400; i++) network.step();

    
        assertEquals("1", cluster.stores().get("abc").apply("GET x"));
        assertEquals("1", cluster.stores().get("def").apply("GET x"));
        assertEquals("1", cluster.stores().get("ghi").apply("GET x"));
       
        assertEquals(1, applies[0]);
        assertEquals(1, applies[1]);
        assertEquals(1, applies[2]);
    }


    private static TestCluster newCluster() {
        return newCluster(new int[3]);
    }

    private static void electAbc(InMemoryNetwork network) {
        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) {
            network.step();
        }
        assertEquals(1, network.leaders().size());
        assertEquals("abc", network.leaders().get(0).getNodeId());
    }

    private record TestCluster(InMemoryNetwork network, Map<String, KeyValueStore> stores) {}


    private static TestCluster newCluster(int[] applies) {
        InMemoryNetwork network = new InMemoryNetwork();
        KeyValueStore abcStore = new KeyValueStore();
        KeyValueStore defStore = new KeyValueStore();
        KeyValueStore ghiStore = new KeyValueStore();
        RaftNode abc = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"),
                () -> 100, new InMemoryStorage(),
                new DeduplicatingStateMachine(counting(abcStore, applies, 0)));
        RaftNode def = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"),
                () -> 150, new InMemoryStorage(),
                new DeduplicatingStateMachine(counting(defStore, applies, 1)));
        RaftNode ghi = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"),
                () -> 200, new InMemoryStorage(),
                new DeduplicatingStateMachine(counting(ghiStore, applies, 2)));
        
        network.register(abc);
        network.register(def);
        network.register(ghi);
        
        return new TestCluster(network, Map.of(
                "abc", abcStore,
                "def", defStore,
                "ghi", ghiStore));
    }

    private static StateMachine counting(KeyValueStore store, int[] applies, int slot) {
        return command -> {
            applies[slot]++;
            return store.apply(command);
        };
    }
}
