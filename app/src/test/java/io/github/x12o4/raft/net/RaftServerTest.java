package io.github.x12o4.raft.net;

import io.github.x12o4.raft.storage.InMemoryStorage;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

class RaftServerTest {

    @Test
    void threeRealNodesElectOneLeader() throws Exception {
        int portA;
        int portB;
        int portC;
        try (ServerSocket socketA = new ServerSocket(0);
                ServerSocket socketB = new ServerSocket(0);
                ServerSocket socketC = new ServerSocket(0)) {
            portA = socketA.getLocalPort();
            portB = socketB.getLocalPort();
            portC = socketC.getLocalPort();
        }

        InetSocketAddress addressA = new InetSocketAddress("127.0.0.1", portA);
        InetSocketAddress addressB = new InetSocketAddress("127.0.0.1", portB);
        InetSocketAddress addressC = new InetSocketAddress("127.0.0.1", portC);

        try (RaftServer nodeA = new RaftServer("a", portA, Map.of("b", addressB, "c", addressC),
                     new InMemoryStorage(), command -> command, 5);
                RaftServer nodeB = new RaftServer("b", portB, Map.of("a", addressA, "c", addressC),
                        new InMemoryStorage(), command -> command, 5);
                RaftServer nodeC = new RaftServer("c", portC, Map.of("a", addressA, "b", addressB),
                        new InMemoryStorage(), command -> command, 5)) {
            nodeA.start();
            nodeB.start();
            nodeC.start();

            assertTrue(awaitExactlyOneLeader(List.of(nodeA, nodeB, nodeC)),
                    "Expected exactly one leader to remain elected");
        }
    }

    private static boolean awaitExactlyOneLeader(List<RaftServer> nodes) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        long stableSince = 0;
        long stableDuration = TimeUnit.MILLISECONDS.toNanos(250);
        while (System.nanoTime() < deadline) {
            int leaderCount = 0;
            for (RaftServer node : nodes) {
                if (node.isLeader()) {
                    leaderCount++;
                }
            }

            long now = System.nanoTime();
            if (leaderCount == 1) {
                if (stableSince == 0) {
                    stableSince = now;
                } else if (now - stableSince >= stableDuration) {
                    return true;
                }
            } else {
                stableSince = 0;
            }
            Thread.sleep(10);
        }
        return false;
    }
}
