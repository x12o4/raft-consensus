package io.github.x12o4.raft.net;

import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.RequestVoteResponse;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

public final class PeerConnection implements AutoCloseable {

    private final String peerId;
    private final InetSocketAddress address;
    private final RaftHandler handler;
    private final BlockingQueue<Object> outbox = new ArrayBlockingQueue<>(100);
    private volatile boolean closed;
    private final Thread sender;
    private static final int CONNECT_TIMEOUT_MILLIS = 1_000;

    public PeerConnection(String peerId, InetSocketAddress address, RaftHandler handler) {
        this.peerId = peerId;
        this.address = address;
        this.handler = handler;
        this.sender = Thread.ofVirtual().name("send-" + peerId).start(this::run);
    }

    public void send(Object message) {
        while (!outbox.offer(message)) {
            outbox.poll();
        }
    }

    private void run() {
        long backoffMillis = 50;
        while (!closed) {
            try (Socket socket = new Socket()) {
                outbox.clear();
                InetSocketAddress target = new InetSocketAddress(address.getHostString(), address.getPort());
                socket.connect(target, CONNECT_TIMEOUT_MILLIS);
                socket.setTcpNoDelay(true);
                backoffMillis = 50;
                DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
                DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
                Thread.ofVirtual().start(() -> readResponses(in, socket));

                while (!closed && !socket.isClosed()) {
                    Object message = outbox.poll(100, TimeUnit.MILLISECONDS);
                    if (message != null) {
                        try {
                            Codec.writeFrame(out, message);
                        } catch (RuntimeException e) {
                            e.printStackTrace();
                        }
                    }
                }
            } catch (IOException e) {
            } catch (InterruptedException e) {
                return;
            }
            try {
                if (!closed) {
                    Thread.sleep(backoffMillis);
                }
            } catch (InterruptedException e) {
                return;
            }
            backoffMillis = Math.min(backoffMillis * 2, 1000);

        }
    }

    private void readResponses(DataInputStream in, Socket socket) {
        try {
            while (!closed) {
                Object message = Codec.readFrame(in);
                try {
                    if (message instanceof RequestVoteResponse r) {
                        handler.handleRequestVoteResponse(r, peerId);
                    } else if (message instanceof AppendEntriesResponse r) {
                        handler.handleAppendEntriesResponse(r, peerId);
                    }
                } catch (RuntimeException e) {
                    e.printStackTrace();
                }
            }
        } catch (IOException e) {
        } finally {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        sender.interrupt();
        try {
            sender.join(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
