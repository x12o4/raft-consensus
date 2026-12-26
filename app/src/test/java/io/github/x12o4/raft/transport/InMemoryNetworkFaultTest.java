package io.github.x12o4.raft.transport;

import io.github.x12o4.raft.core.RaftNode;
import io.github.x12o4.raft.core.Role;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class InMemoryNetworkFaultTest {

    @Test
    void dropsEveryMessageAtDropRateOne() {
        TestNetwork testNetwork = newTestNetwork(42);
        testNetwork.network().setDropRate(1);

        sendVote(testNetwork.network(), "candidate-a");
        testNetwork.network().deliverAll();

        assertEquals(0, testNetwork.voter().getCurrentTerm());
        assertNull(testNetwork.voter().getVotedFor());
    }

    @Test
    void dropsResponsesToo() {
        TestNetwork testNetwork = newTestNetwork(42);
        RaftNode candidate = testNetwork.candidateA();
        candidate.becomeCandidate();
        sendVote(testNetwork.network(), "candidate-a");
        testNetwork.network().setDropRate(1);

        testNetwork.network().deliverAll();

        assertEquals(1, testNetwork.voter().getCurrentTerm());
        assertEquals(Role.CANDIDATE, candidate.getCurrentRole());
    }

    @Test
    void seededDelaysCanReorderMessagesAndStayWithinTheConfiguredBound() {
        int maxDelay = 2;
        long seed = seedWithDifferentDelays(maxDelay);
        Random expectedRandom = new Random(seed);
        long firstDelay = expectedRandom.nextLong((long) maxDelay + 1);
        long secondDelay = expectedRandom.nextLong((long) maxDelay + 1);
        String expectedVote = firstDelay < secondDelay ? "candidate-a" : "candidate-b";

        TestNetwork testNetwork = newTestNetwork(seed);
        testNetwork.network().setMaxDelay(maxDelay);
        sendVote(testNetwork.network(), "candidate-a");
        sendVote(testNetwork.network(), "candidate-b");

        testNetwork.network().deliverAll();
        for (int i = 0; i < maxDelay; i++) {
            testNetwork.network().step();
        }
        testNetwork.network().deliverAll();

        assertEquals(expectedVote, testNetwork.voter().getVotedFor());
    }

    @Test
    void rejectsInvalidFaultSettings() {
        InMemoryNetwork network = new InMemoryNetwork(1);

        assertThrows(IllegalArgumentException.class, () -> network.setDropRate(-0.1));
        assertThrows(IllegalArgumentException.class, () -> network.setDropRate(1.1));
        assertThrows(IllegalArgumentException.class, () -> network.setDropRate(Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> network.setMaxDelay(-1));
    }

    private static long seedWithDifferentDelays(int maxDelay) {
        for (long seed = 0; ; seed++) {
            Random random = new Random(seed);
            if (random.nextLong((long) maxDelay + 1)
                    != random.nextLong((long) maxDelay + 1)) {
                return seed;
            }
        }
    }

    private static void sendVote(InMemoryNetwork network, String candidateId) {
        network.transportFor(candidateId).sendRequestVote(
                "voter", new RequestVoteRequest(1, candidateId, 0, 0));
    }

    private static TestNetwork newTestNetwork(long seed) {
        InMemoryNetwork network = new InMemoryNetwork(seed);
        RaftNode candidateA = new RaftNode(
                "candidate-a", Set.of("voter"), network.transportFor("candidate-a"), () -> 100);
        RaftNode candidateB = new RaftNode(
                "candidate-b", Set.of("voter"), network.transportFor("candidate-b"), () -> 100);
        RaftNode voter = new RaftNode(
                "voter", Set.of("candidate-a", "candidate-b"),
                network.transportFor("voter"), () -> 100);
        network.register(candidateA);
        network.register(candidateB);
        network.register(voter);
        return new TestNetwork(network, candidateA, voter);
    }

    private record TestNetwork(InMemoryNetwork network, RaftNode candidateA, RaftNode voter) {
    }
}
