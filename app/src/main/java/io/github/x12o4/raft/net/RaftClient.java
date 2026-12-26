package io.github.x12o4.raft.net;

import io.github.x12o4.raft.core.DeduplicatingStateMachine;
import io.github.x12o4.raft.rpc.ClientRequest;
import io.github.x12o4.raft.rpc.ClientResponse;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public final class RaftClient {
    private static final long TOTAL_TIMEOUT_MILLIS = 15_000;
    private static final int CONNECT_TIMEOUT_MILLIS = 1_000;
    private static final int READ_TIMEOUT_MILLIS = 7_000; // must exceed the server's commit wait (5 s)
    private static final long RETRY_PAUSE_MILLIS = 100;

    private final Map<String, InetSocketAddress> nodes;
    private final List<String> nodeIds; // fixed order, used for rotating
    private final String clientId = UUID.randomUUID().toString();
    private long nextSequence = 1;
    private String target; // node id to try next

    public RaftClient(Map<String, InetSocketAddress> nodes) {
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("nodes map cannot be empty");
        }
        this.nodes = Map.copyOf(nodes);
        nodeIds = new ArrayList<>(nodes.keySet());
        target = nodeIds.get(0);
    }

    private ClientResponse send(InetSocketAddress address, ClientRequest request) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(address, CONNECT_TIMEOUT_MILLIS);
            socket.setSoTimeout(READ_TIMEOUT_MILLIS);
            socket.setTcpNoDelay(true);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            Codec.writeFrame(out, request);
            out.flush();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            Object reply = Codec.readFrame(in);
            if (reply instanceof ClientResponse response) {
                return response;
            } else {
                throw new IOException("unexpected reply: " + reply);
            }
        }
    }

    // An IOException cannot tell the caller whether the command committed before its reply was lost.
    public synchronized String execute(String payload) throws IOException {
        // one command at a time per client: the dedupe wrapper only remembers the last sequence
        ClientRequest request = new ClientRequest(
                DeduplicatingStateMachine.format(clientId, nextSequence++, payload));
        // built ONCE: every retry below sends this identical request

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TOTAL_TIMEOUT_MILLIS);
        while (System.nanoTime() < deadline) {
            ClientResponse response;
            try {
                response = send(nodes.get(target), request);
            } catch (IOException e) {
                rotate();
                pauseBeforeRetry();
                continue;
            }

            switch (response.status()) {
                case OK -> {
                    return response.result();
                }
                case NOT_LEADER -> {
                    String leaderHint = response.leaderHint();
                    if (leaderHint != null && nodes.containsKey(leaderHint) && !leaderHint.equals(target)) {
                        target = leaderHint;
                    } else {
                        rotate();
                        pauseBeforeRetry();
                    }
                }
                case ERROR -> {
                    rotate();
                    pauseBeforeRetry();
                }
            }
        }
        throw new IOException("no leader reachable within " + TOTAL_TIMEOUT_MILLIS + " ms");
    }

    private void rotate() {
        int currentIndex = nodeIds.indexOf(target);
        target = nodeIds.get((currentIndex + 1) % nodeIds.size());
    }

    private void pauseBeforeRetry() throws IOException {
        try {
            Thread.sleep(RETRY_PAUSE_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while waiting to retry", e);
        }
    }
}

