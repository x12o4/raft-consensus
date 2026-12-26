package io.github.x12o4.raft.net;

import io.github.x12o4.raft.core.DeduplicatingStateMachine;
import io.github.x12o4.raft.kv.KeyValueStore;
import io.github.x12o4.raft.storage.FileStorage;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class RealCluster implements AutoCloseable {
    private final String[] ids;
    private final int[] ports;
    private final RaftServer[] servers;
    private final Map<String, InetSocketAddress> addresses;

    RealCluster(int size, Path dir) throws IOException {
        if (size < 1) {
            throw new IllegalArgumentException("cluster size must be positive");
        }
        Files.createDirectories(dir);
        ids = new String[size];
        for (int i = 0; i < size; i++) {
            ids[i] = "node-" + i;
        }
        ports = freePorts(size);
        servers = new RaftServer[size];

        Map<String, InetSocketAddress> allAddresses = new LinkedHashMap<>();
        for (int i = 0; i < size; i++) {
            allAddresses.put(ids[i], new InetSocketAddress("127.0.0.1", ports[i]));
        }
        addresses = Map.copyOf(allAddresses);

        try {
            for (int i = 0; i < size; i++) {
                Map<String, InetSocketAddress> peers = new LinkedHashMap<>();
                for (int j = 0; j < size; j++) {
                    if (i != j) {
                        peers.put(ids[j], addresses.get(ids[j]));
                    }
                }
                servers[i] = new RaftServer(
                        ids[i],
                        ports[i],
                        peers,
                        new FileStorage(dir.resolve(ids[i] + ".state")),
                        new DeduplicatingStateMachine(new KeyValueStore()),
                        10);
            }
            for (RaftServer server : servers) {
                server.start();
            }
        } catch (IOException | RuntimeException e) {
            close();
            throw e;
        }
    }

    Map<String, InetSocketAddress> addresses() {
        return addresses;
    }

    int leaderIndex() {
        int leader = -1;
        for (int i = 0; i < servers.length; i++) {
            if (servers[i] != null && servers[i].isLeader()) {
                if (leader != -1) { 
                    return -1;
                }
                leader = i;
            }
        }
        return leader;
    }

    int awaitLeader(long timeoutMillis) throws InterruptedException {
        int[] leader = {-1};
        Await.eventually(timeoutMillis, () -> {
            leader[0] = leaderIndex();
            return leader[0] != -1;
        });
        return leader[0];
    }

    void kill(int index) {
        RaftServer server = servers[index];
        if (server != null) {
            server.close();
            servers[index] = null;
        }
    }

    @Override
    public void close() {
        for (int i = 0; i < servers.length; i++) {
            kill(i);
        }
    }

    private static int[] freePorts(int count) throws IOException {
        List<ServerSocket> reservations = new ArrayList<>();
        try {
            for (int i = 0; i < count; i++) {
                reservations.add(new ServerSocket(0));
            }
            return reservations.stream().mapToInt(ServerSocket::getLocalPort).toArray();
        } finally {
            IOException closeFailure = null;
            for (ServerSocket reservation : reservations) {
                try {
                    reservation.close();
                } catch (IOException e) {
                    if (closeFailure == null) {
                        closeFailure = e;
                    } else {
                        closeFailure.addSuppressed(e);
                    }
                }
            }
            if (closeFailure != null) {
                throw closeFailure;
            }
        }
    }
}
