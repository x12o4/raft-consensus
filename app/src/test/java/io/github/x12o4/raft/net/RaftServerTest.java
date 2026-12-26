package io.github.x12o4.raft.net;

import io.github.x12o4.raft.core.DeduplicatingStateMachine;
import io.github.x12o4.raft.rpc.ClientRequest;
import io.github.x12o4.raft.rpc.ClientResponse;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RaftServerTest {

    @Test
    void leaderAcceptsClientRequestOverSocket(@TempDir Path dir) throws Exception {
        try (RealCluster cluster = new RealCluster(3, dir)) {
            int leaderIndex = cluster.awaitLeader(10_000);
            String leaderId = "node-" + leaderIndex;
            ClientRequest request = new ClientRequest(
                    DeduplicatingStateMachine.format("c1", 1, "SET x 1"));

            ClientResponse response = sendClientRequest(
                    cluster.addresses().get(leaderId), request);

            assertEquals(ClientResponse.Status.OK, response.status());
            assertEquals("OK", response.result());
        }
    }

    @Test
    void followerRespondsWithLeaderIdOverSocket(@TempDir Path dir) throws Exception {
        try (RealCluster cluster = new RealCluster(3, dir)) {
            int leaderIndex = cluster.awaitLeader(10_000);
            String leaderId = "node-" + leaderIndex;
            String followerId = "node-" + ((leaderIndex + 1) % 3);
            InetSocketAddress followerAddress = cluster.addresses().get(followerId);
            ClientRequest request = new ClientRequest(
                    DeduplicatingStateMachine.format("c1", 1, "SET x 1"));
            AtomicReference<ClientResponse> response = new AtomicReference<>();

            Await.eventually(5_000, () -> {
                try {
                    response.set(sendClientRequest(followerAddress, request));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                return response.get().status() == ClientResponse.Status.NOT_LEADER
                        && leaderId.equals(response.get().leaderHint());
            });

            assertEquals(ClientResponse.Status.NOT_LEADER, response.get().status());
            assertEquals(leaderId, response.get().leaderHint());
        }
    }

    private static ClientResponse sendClientRequest(
            InetSocketAddress address, ClientRequest request) throws IOException {
        try (Socket socket = new Socket(address.getHostString(), address.getPort())) {
            socket.setSoTimeout(5000);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());
            Codec.writeFrame(out, request);
            out.flush();
            return (ClientResponse) Codec.readFrame(in);
        }
    }
}
