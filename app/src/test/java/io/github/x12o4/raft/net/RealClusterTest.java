package io.github.x12o4.raft.net;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class RealClusterTest {

    @Test
    void writesSurviveLeaderKill(@TempDir Path dir) throws Exception {
        try (RealCluster cluster = new RealCluster(3, dir)) {
            cluster.awaitLeader(10_000);
            RaftClient client = new RaftClient(cluster.addresses());

            assertEquals("OK", client.execute("SET x 1"));

            int oldLeader = cluster.awaitLeader(5_000);
            cluster.kill(oldLeader);
            int newLeader = cluster.awaitLeader(10_000);

            assertNotEquals(oldLeader, newLeader);
            assertEquals("1", client.execute("GET x"));
            assertEquals("OK", client.execute("SET x 2"));
        }
    }

    @Test
    void wholeClusterRestartKeepsData(@TempDir Path dir) throws Exception {
        try (RealCluster cluster = new RealCluster(3, dir)) {
            cluster.awaitLeader(10_000);
            RaftClient client = new RaftClient(cluster.addresses());
            assertEquals("OK", client.execute("SET x 1"));
        }

        try (RealCluster cluster = new RealCluster(3, dir)) {
            cluster.awaitLeader(10_000);
            RaftClient client = new RaftClient(cluster.addresses());

            assertEquals("1", client.execute("GET x"));
        }
    }
}
