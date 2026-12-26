package io.github.x12o4.raft.net;

import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.ClientRequest;
import io.github.x12o4.raft.rpc.ClientResponse;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class InboundServerTest {

    @Test
    void answersClientRequestWithTheHandlersResponse() throws Exception {
        CannedHandler handler = new CannedHandler();
        try (InboundServer server = new InboundServer(0, handler);
                Socket client = new Socket("127.0.0.1", server.port())) {
            client.setSoTimeout(5000);
            DataOutputStream out = new DataOutputStream(client.getOutputStream());
            DataInputStream in = new DataInputStream(client.getInputStream());
            ClientRequest request = new ClientRequest("SET key value");

            Codec.writeFrame(out, request);

            assertEquals(
                    new ClientResponse(ClientResponse.Status.OK, request.command(), null),
                    Codec.readFrame(in));
            assertEquals(request, handler.requests.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void answersRequestVoteWithTheHandlersResponse() throws Exception {
        CannedHandler handler = new CannedHandler();
        try (InboundServer server = new InboundServer(0, handler);
                Socket client = new Socket("127.0.0.1", server.port())) {
            client.setSoTimeout(5000);
            DataOutputStream out = new DataOutputStream(client.getOutputStream());
            DataInputStream in = new DataInputStream(client.getInputStream());

            RequestVoteRequest request = new RequestVoteRequest(3, "abc", 7, 2);
            Codec.writeFrame(out, request);

            assertEquals(new RequestVoteResponse(3, true), Codec.readFrame(in));
            assertEquals(request, handler.requests.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void closesConnectionOnGarbageFrameAndContinuesServing() throws Exception {
        CannedHandler handler = new CannedHandler();
        try (InboundServer server = new InboundServer(0, handler);
                Socket bad = new Socket("127.0.0.1", server.port())) {
            bad.setSoTimeout(5000);
            bad.getOutputStream().write(new byte[] {0x7f, 0x7f, 0x7f, 0x7f});
            bad.getOutputStream().flush();
            assertEquals(-1, bad.getInputStream().read());

            assertVoteAnswered(server, handler);
        }
    }

    @Test
    void closesConnectionWhenHandlerThrowsAndContinuesServing() throws Exception {
        CannedHandler handler = new CannedHandler();
        handler.failOnAppend = true;
        try (InboundServer server = new InboundServer(0, handler);
                Socket bad = new Socket("127.0.0.1", server.port())) {
            bad.setSoTimeout(5000);
            AppendEntriesRequest request = new AppendEntriesRequest(3, "abc", 0, 0, List.of(), 0);
            Codec.writeFrame(new DataOutputStream(bad.getOutputStream()), request);
            assertEquals(-1, bad.getInputStream().read());
            assertEquals(request, handler.requests.poll(5, TimeUnit.SECONDS));

            assertVoteAnswered(server, handler);
        }
    }

    @Test
    void connectsTcpTransportToInboundServer() throws Exception {
        CannedHandler serverHandler = new CannedHandler();
        RecordingHandler clientHandler = new RecordingHandler();
        try (InboundServer server = new InboundServer(0, serverHandler);
                TcpTransport transport = new TcpTransport(
                        Map.of("b", new InetSocketAddress("127.0.0.1", server.port())),
                        clientHandler)) {
            RequestVoteRequest request = new RequestVoteRequest(3, "a", 7, 2);
            RecordingHandler.ReceivedResponse received = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (received == null && System.nanoTime() < deadline) {
                transport.sendRequestVote("b", request);
                received = clientHandler.responses.poll(50, TimeUnit.MILLISECONDS);
            }

            assertNotNull(received, "transport did not receive a response");
            assertEquals(new RequestVoteResponse(3, true), received.response());
            assertEquals("b", received.peerId());
        }
    }

    private static void assertVoteAnswered(InboundServer server, CannedHandler handler) throws Exception {
        try (Socket client = new Socket("127.0.0.1", server.port())) {
            client.setSoTimeout(5000);
            DataOutputStream out = new DataOutputStream(client.getOutputStream());
            DataInputStream in = new DataInputStream(client.getInputStream());
            RequestVoteRequest request = new RequestVoteRequest(4, "still-serving", 8, 3);
            Codec.writeFrame(out, request);

            assertEquals(new RequestVoteResponse(4, true), Codec.readFrame(in));
            assertEquals(request, handler.requests.poll(5, TimeUnit.SECONDS));
        }
    }

    private static final class CannedHandler implements RaftHandler {
        final BlockingQueue<Object> requests = new LinkedBlockingQueue<>();
        volatile boolean failOnAppend;

        @Override
        public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
            requests.add(request);
            return new RequestVoteResponse(request.term(), true);
        }

        @Override
        public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
            requests.add(request);
            if (failOnAppend) {
                throw new IllegalStateException("expected test failure");
            }
            return new AppendEntriesResponse(
                    request.term(), true, request.prevLogIndex() + request.entries().size());
        }

        @Override
        public ClientResponse handleClientRequest(ClientRequest request) {
            requests.add(request);
            return new ClientResponse(ClientResponse.Status.OK, request.command(), null);
        }

        @Override
        public void handleRequestVoteResponse(RequestVoteResponse response, String peerId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void handleAppendEntriesResponse(AppendEntriesResponse response, String peerId) {
            throw new UnsupportedOperationException();
        }
    }
}
