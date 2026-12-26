package io.github.x12o4.raft.net;

import io.github.x12o4.raft.core.RaftNode;
import io.github.x12o4.raft.core.NotLeaderException;
import io.github.x12o4.raft.core.Role;
import io.github.x12o4.raft.core.StateMachine;
import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.ClientRequest;
import io.github.x12o4.raft.rpc.ClientResponse;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;
import io.github.x12o4.raft.storage.Storage;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

public final class RaftServer implements RaftHandler, AutoCloseable {

    private final EventLoop loop = new EventLoop();
    private final RaftNode node;
    private final TcpTransport transport;
    private final int listenPort;
    private final long tickMillis;
    private InboundServer inbound;
    private Ticker ticker;

    public RaftServer(String id, int listenPort, Map<String, InetSocketAddress> peers,
                      Storage storage, StateMachine stateMachine, long tickMillis) {
        this.listenPort = listenPort;
        this.tickMillis = tickMillis;
        // PeerConnections only call back after a request is sent, which starts after start() begins ticking.
        this.transport = new TcpTransport(peers, this);
        this.node = new RaftNode(id, peers.keySet(), transport,
                () -> ThreadLocalRandom.current().nextInt(
                        RaftNode.MIN_ELECTION_TIMEOUT, RaftNode.MAX_ELECTION_TIMEOUT),
                storage, stateMachine);
    }

    public void start() throws IOException {
        // start listening and ticking only after the node exists
        inbound = new InboundServer(listenPort, this);
        ticker = new Ticker(loop, node::tick, tickMillis);
    }

    // incoming requests
    @Override
    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        return callOnEventLoop(() -> node.handleRequestVote(request));
    }

    @Override
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        return callOnEventLoop(() -> node.handleAppendEntries(request));
    }

    @Override
    public ClientResponse handleClientRequest(ClientRequest request) {
        try {
            CompletableFuture<String> result =
                    callOnEventLoop(() -> node.submit(request.command()));
            return new ClientResponse(
                    ClientResponse.Status.OK, result.get(5, TimeUnit.SECONDS), null);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof NotLeaderException notLeader) {
                return new ClientResponse(
                        ClientResponse.Status.NOT_LEADER, "not leader", notLeader.getLeaderHint());
            }
            return new ClientResponse(
                    ClientResponse.Status.ERROR,
                    cause == null ? e.getMessage() : cause.getMessage(),
                    null);
        } catch (TimeoutException e) {
            return new ClientResponse(ClientResponse.Status.ERROR, "timeout", null);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ClientResponse(ClientResponse.Status.ERROR, "interrupted", null);
        } catch (RuntimeException e) {
            return new ClientResponse(ClientResponse.Status.ERROR, e.getMessage(), null);
        }
    }

    // responses to our own requests
    @Override
    public void handleRequestVoteResponse(RequestVoteResponse response, String peerId) {
        loop.execute(() -> node.handleRequestVoteResponse(response, peerId));
    }

    @Override
    public void handleAppendEntriesResponse(AppendEntriesResponse response, String peerId) {
        loop.execute(() -> node.handleAppendEntriesResponse(response, peerId));
    }

    boolean isLeader() {
        return callOnEventLoop(() -> node.getCurrentRole() == Role.LEADER);
    }

    private <T> T callOnEventLoop(Supplier<T> task) {
        try {
            return loop.call(task).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } catch (ExecutionException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void close() {
        if (ticker != null) {
            ticker.close();
        }
        if (inbound != null) {
            inbound.close();
        }
        transport.close();
        loop.close();
    }

    
}
