package io.github.x12o4.raft.net;

import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.ClientRequest;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

final class InboundServer implements AutoCloseable {

    private final ServerSocket serverSocket;
    private final RaftHandler handler;
    private final Set<Socket> open = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    InboundServer(int port, RaftHandler handler) throws IOException {
        this.serverSocket = new ServerSocket(port); 
        this.handler = handler;
        Thread.ofVirtual().name("accept-" + port).start(this::acceptLoop);
    }

    int port() {
        return serverSocket.getLocalPort();
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket socket = serverSocket.accept();
                socket.setTcpNoDelay(true);
                open.add(socket);
                Thread.ofVirtual().start(() -> serve(socket));
            } catch (IOException e) {
                if (closed || serverSocket.isClosed()) {
                    return;
                }
                e.printStackTrace();
            }
        }

    }

    private void serve(Socket socket) {
        try (socket) {
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            while (!closed) {
                Object message = Codec.readFrame(in);
                Object response = switch (message) {
                    case RequestVoteRequest r -> handler.handleRequestVote(r);
                    case AppendEntriesRequest r -> handler.handleAppendEntries(r);
                    case ClientRequest r -> handler.handleClientRequest(r);
                    default -> null; // ignore it
                };
                if (response != null) {
                    Codec.writeFrame(out, response);
                }
            }
        } catch (IOException e) {
            // normal during shutdown
        } catch (RuntimeException e) {
            e.printStackTrace(); 
        } finally {
            open.remove(socket);
        }
    }

    @Override
    public void close() {
        closed = true;
        try {
            serverSocket.close();
        } catch (IOException e) {
        }
        for (Socket socket : open) {
            try {
                socket.close();
            } catch (IOException e) {
            }
        }
    }
}
