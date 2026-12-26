package io.github.x12o4.raft.net;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RaftClientTest {

    @Test
    void executesSetAndGetAgainstRealCluster(@TempDir Path dir) throws Exception {
        try (RealCluster cluster = new RealCluster(3, dir)) {
            cluster.awaitLeader(10_000);
            RaftClient client = new RaftClient(cluster.addresses());

            assertEquals("OK", client.execute("SET x 1"));
            assertEquals("1", client.execute("GET x"));
        }
    }

    @Test
    void rotatesPastDeadAddress(@TempDir Path dir) throws Exception {
        try (RealCluster cluster = new RealCluster(3, dir)) {
            cluster.awaitLeader(10_000);
            InetSocketAddress deadAddress;
            try (ServerSocket deadPort = new ServerSocket(0)) {
                deadAddress = new InetSocketAddress("127.0.0.1", deadPort.getLocalPort());
            }

            Map<String, InetSocketAddress> addresses = new LinkedHashMap<>();
            addresses.put("dead", deadAddress);
            addresses.putAll(cluster.addresses());

            assertEquals("OK", new RaftClient(addresses).execute("SET x 1"));
        }
    }
}
