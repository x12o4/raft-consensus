package io.github.x12o4.raft.net;

import io.github.x12o4.raft.core.DeduplicatingStateMachine;
import io.github.x12o4.raft.kv.KeyValueStore;
import io.github.x12o4.raft.rpc.ClientRequest;
import io.github.x12o4.raft.rpc.ClientResponse;
import io.github.x12o4.raft.storage.InMemoryStorage;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class RaftServerTest {

    @Test
    void leaderAcceptsClientRequestOverSocket() throws Exception {
        try (ThreeNodeCluster cluster = new ThreeNodeCluster()) {
            String leaderId = cluster.awaitLeader();
            assertNotNull(leaderId, "Expected one elected leader");

            ClientRequest request = new ClientRequest(
                    DeduplicatingStateMachine.format("c1", 1, "SET x 1"));
            ClientResponse response = sendClientRequest(cluster.port(leaderId), request);

            assertEquals(ClientResponse.Status.OK, response.status());
            assertEquals("OK", response.result());
        }
    }

    @Test
    void followerRespondsWithLeaderIdOverSocket() throws Exception {
        try (ThreeNodeCluster cluster = new ThreeNodeCluster()) {
            String leaderId = cluster.awaitLeader();
            assertNotNull(leaderId, "Expected one elected leader");
            String followerId = cluster.nodes.keySet().stream()
                    .filter(id -> !id.equals(leaderId))
                    .findFirst()
                    .orElseThrow();
            ClientRequest request = new ClientRequest(
                    DeduplicatingStateMachine.format("c1", 1, "SET x 1"));

            ClientResponse response = eventuallyClientRequestHasLeaderHint(
                    cluster.port(followerId), request, leaderId);

            assertEquals(ClientResponse.Status.NOT_LEADER, response.status());
            assertEquals(leaderId, response.leaderHint());
        }
    }

    private static ClientResponse sendClientRequest(int port, ClientRequest request) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(5000);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());
            Codec.writeFrame(out, request);
            return (ClientResponse) Codec.readFrame(in);
        }
    }

    private static ClientResponse eventuallyClientRequestHasLeaderHint(
            int port, ClientRequest request, String leaderId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        ClientResponse response;
        do {
            response = sendClientRequest(port, request);
            if (response.status() == ClientResponse.Status.NOT_LEADER
                    && leaderId.equals(response.leaderHint())) {
                return response;
            }
            Thread.sleep(25);
        } while (System.nanoTime() < deadline);
        return response;
    }

    private static int[] freePorts() throws IOException {
        try (ServerSocket socketA = new ServerSocket(0);
                ServerSocket socketB = new ServerSocket(0);
                ServerSocket socketC = new ServerSocket(0)) {
            return new int[] {
                    socketA.getLocalPort(), socketB.getLocalPort(), socketC.getLocalPort()
            };
        }
    }

    private static final class ThreeNodeCluster implements AutoCloseable {
        private final Map<String, RaftServer> nodes;
        private final Map<String, Integer> ports;

        ThreeNodeCluster() throws IOException {
            int[] ports = freePorts();
            InetSocketAddress addressA = new InetSocketAddress("127.0.0.1", ports[0]);
            InetSocketAddress addressB = new InetSocketAddress("127.0.0.1", ports[1]);
            InetSocketAddress addressC = new InetSocketAddress("127.0.0.1", ports[2]);

            RaftServer nodeA = new RaftServer("a", ports[0],
                    Map.of("b", addressB, "c", addressC),
                    new InMemoryStorage(), new DeduplicatingStateMachine(new KeyValueStore()), 5);
            RaftServer nodeB = new RaftServer("b", ports[1],
                    Map.of("a", addressA, "c", addressC),
                    new InMemoryStorage(), new DeduplicatingStateMachine(new KeyValueStore()), 5);
            RaftServer nodeC = new RaftServer("c", ports[2],
                    Map.of("a", addressA, "b", addressB),
                    new InMemoryStorage(), new DeduplicatingStateMachine(new KeyValueStore()), 5);
            try {
                nodeA.start();
                nodeB.start();
                nodeC.start();
            } catch (IOException | RuntimeException e) {
                nodeA.close();
                nodeB.close();
                nodeC.close();
                throw e;
            }
            this.nodes = Map.of("a", nodeA, "b", nodeB, "c", nodeC);
            this.ports = Map.of("a", ports[0], "b", ports[1], "c", ports[2]);
        }

        String awaitLeader() throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            long stableSince = 0;
            long stableDuration = TimeUnit.MILLISECONDS.toNanos(250);
            String stableLeaderId = null;
            while (System.nanoTime() < deadline) {
                String leaderId = null;
                int leaderCount = 0;
                for (var node : nodes.entrySet()) {
                    if (node.getValue().isLeader()) {
                        leaderId = node.getKey();
                        leaderCount++;
                    }
                }

                long now = System.nanoTime();
                if (leaderCount == 1) {
                    if (leaderId.equals(stableLeaderId)) {
                        if (now - stableSince >= stableDuration) {
                            return leaderId;
                        }
                    } else {
                        stableLeaderId = leaderId;
                        stableSince = now;
                    }
                } else {
                    stableLeaderId = null;
                    stableSince = 0;
                }
                Thread.sleep(10);
            }
            return null;
        }

        int port(String nodeId) {
            return ports.get(nodeId);
        }

        @Override
        public void close() {
            nodes.values().forEach(RaftServer::close);
        }
    }
}
