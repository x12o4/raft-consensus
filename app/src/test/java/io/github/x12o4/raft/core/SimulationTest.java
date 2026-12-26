package io.github.x12o4.raft.core;

import java.util.Random;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SimulationTest {

    static LongStream seeds() {
        return LongStream.range(0, 200);
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void clusterStaysSafeUnderRandomFaults(long seed) {
        run(seed);
    }

    @Test
    void sameSeedProducesSameFingerprint() {
        assertEquals(run(7), run(7));
    }

    static String run(long seed) {
        try {
            return runSimulation(seed);
        } catch (AssertionError failure) {
            throw new AssertionError("simulation failed for seed " + seed, failure);
        }
    }

    private static String runSimulation(long seed) {
        Random random = new Random(seed);
        SimulationCluster cluster = new SimulationCluster(seed);
        var network = cluster.network();
        network.setDropRate(random.nextDouble() * 0.3);
        network.setMaxDelay(random.nextInt(6));
        InvariantChecker checker = new InvariantChecker();

        for (int step = 0; step < 3000; step++) {
            cluster.injectFault(random);
            network.step();
            checker.check(network, step);
        }

        cluster.heal();
        boolean elected = false;
        for (int step = 0; step < 2000; step++) {
            network.step();
            checker.check(network, 3000 + step);
            if (cluster.hasSingleLeaderAndEqualTerms()) {
                elected = true;
                break;
            }
        }
        if (!elected) {
            throw new AssertionError("did not elect one leader at a common term after healing");
        }

        RaftNode leader = network.leaders().get(0);
        int index = leader.propose("final");
        if (index < 0) {
            throw new AssertionError("leader rejected final command");
        }

        for (int step = 0; step < 2000; step++) {
            network.step();
            checker.check(network, 5000 + step);
            if (cluster.committedEverywhereWithEqualLogs(index)) {
                return cluster.fingerprint();
            }
        }
        throw new AssertionError(
                "did not converge after healing: " + cluster.diagnosticState());
    }
}
