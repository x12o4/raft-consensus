package io.github.x12o4.raft.net;

import java.io.IOException;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.ServerSocket;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.x12o4.raft.core.LogEntry;
import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.ClientRequest;
import io.github.x12o4.raft.rpc.ClientResponse;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PeerConnectionTest {

    @Test
    void sendsMessageToPeer() throws IOException {
        try (FakeServer server = new FakeServer();
                PeerConnection connection = new PeerConnection(
                        "def", new InetSocketAddress("127.0.0.1", server.port()), emptyHandler());
                Socket socket = server.accept()) {
            socket.setSoTimeout(5000);
            Object message = new RequestVoteRequest(3, "leader", 7, 2);

            connection.send(message);

            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            assertEquals(message, Codec.readFrame(in));
        }
    }

    @Test
    void keepsReadingResponsesAfterTenFramesAndHandlerFailure() throws IOException, InterruptedException {
        AtomicInteger handled = new AtomicInteger();
        CountDownLatch subsequentResponses = new CountDownLatch(11);
        RaftHandler handler = new RaftHandler() {
            @Override
            public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
                return null;
            }

            @Override
            public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
                return null;
            }

            @Override
            public ClientResponse handleClientRequest(ClientRequest request) {
                return null;
            }

            @Override
            public void handleRequestVoteResponse(RequestVoteResponse response, String peerId) {
            }

            @Override
            public void handleAppendEntriesResponse(AppendEntriesResponse response, String peerId) {
                if (handled.incrementAndGet() == 1) {
                    throw new IllegalStateException("simulated handler failure");
                }
                subsequentResponses.countDown();
            }
        };
        try (FakeServer server = new FakeServer();
                PeerConnection connection = new PeerConnection(
                        "def", new InetSocketAddress("127.0.0.1", server.port()), handler);
                Socket socket = server.accept()) {
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            for (int i = 0; i < 12; i++) {
                Codec.writeFrame(out, new AppendEntriesResponse(3, true, i));
            }

            assertTrue(subsequentResponses.await(5, TimeUnit.SECONDS));
            assertEquals(12, handled.get());
        }
    }

    @Test
    void dropsUnencodableMessageAndContinuesSending() throws IOException {
        try (FakeServer server = new FakeServer();
                PeerConnection connection = new PeerConnection(
                        "def", new InetSocketAddress("127.0.0.1", server.port()), emptyHandler());
                Socket socket = server.accept()) {
            socket.setSoTimeout(5000);
            connection.send(new AppendEntriesRequest(
                    3, "leader", 0, 0, List.of(new LogEntry(3, "x".repeat(70_000))), 0));
            Object validMessage = new RequestVoteRequest(3, "leader", 7, 2);
            connection.send(validMessage);

            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            assertEquals(validMessage, Codec.readFrame(in));
        }
    }

    private static RaftHandler emptyHandler() {
        return new RaftHandler() {
            @Override
            public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
                return null;
            }

            @Override
            public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
                return null;
            }

            @Override
            public ClientResponse handleClientRequest(ClientRequest request) {
                return null;
            }

            @Override
            public void handleRequestVoteResponse(RequestVoteResponse response, String peerId) {
            }

            @Override
            public void handleAppendEntriesResponse(AppendEntriesResponse response, String peerId) {
            }
        };
    }

    private static final class FakeServer implements AutoCloseable {
        final ServerSocket serverSocket;

        FakeServer() throws IOException {
            serverSocket = new ServerSocket(0);
            serverSocket.setSoTimeout(5000);
        }

        int port() {
            return serverSocket.getLocalPort();
        }

        Socket accept() throws IOException {
            Socket socket = serverSocket.accept();
            socket.setSoTimeout(5000);
            return socket;
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
        }
    }
}
