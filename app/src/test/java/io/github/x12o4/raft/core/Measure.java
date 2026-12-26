package io.github.x12o4.raft.core;

import io.github.x12o4.raft.transport.InMemoryNetwork;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;

public final class Measure {
    private static final int SEEDS = 200;
    private static final int MAX_STEPS = 5_000;
    private static final int SETTLE_STEPS = 200;
    private static final int COMMIT_SAMPLES_PER_SEED = 20;
    private static final int AVAILABILITY_STEPS = 3_000;
    private static final double[] DROP_RATES = {0.0, 0.10, 0.30};

    private Measure() {
    }

    public static void main(String[] args) {
        System.out.println("Simulated ticks; 3 nodes; " + SEEDS
                + " seeds per row; election timeout 100-199 ticks; heartbeat 50 ticks.");
        System.out.println();
        System.out.println("| Measurement | Drop rate | Median | p99 | Max | No leader | Timed out | Lost leader |");
        System.out.println("|---|---|---|---|---|---|---|---|");
        for (double drop : DROP_RATES) {
            row("Cold-start election", drop, coldStart(drop));
        }
        for (double drop : DROP_RATES) {
            row("Re-election after leader crash", drop, failover(drop));
        }
        for (double drop : DROP_RATES) {
            row("Commit latency", drop, commitLatency(drop));
        }

        System.out.println();
        System.out.println("| Drop rate | Quorum possible | Quorum served when possible |");
        System.out.println("|---|---|---|");
        for (double drop : DROP_RATES) {
            Availability availability = availability(drop);
            System.out.printf("| %d%% | %.1f%% | %.1f%% |%n",
                    Math.round(drop * 100),
                    availability.possiblePercentage(),
                    availability.servedPercentage());
        }
    }

    // ---- helpers ----

/** Steps the network until the condition holds. Returns the steps taken, or -1 if MAX_STEPS pass first. */
    private static int stepsUntil(InMemoryNetwork network, BooleanSupplier condition) {
        for (int steps = 0; steps <= MAX_STEPS; steps++) {
            if (condition.getAsBoolean()) {
                return steps;
            }
            network.step();
        }
        return -1;
    }

    private static boolean exactlyOneLeader(InMemoryNetwork network) {
        return network.leaders().size() == 1;
    }

    private static RaftNode singleLeader(InMemoryNetwork network) {
        List<RaftNode> leaders = new ArrayList<>(network.leaders());
        return leaders.size() == 1 ? leaders.get(0) : null;
    }

    /** A cluster with a leader elected and given time to settle, or null if no leader appeared. */
    private static SimulationCluster settledCluster(long seed, double drop) {
        SimulationCluster cluster = new SimulationCluster(seed);
        InMemoryNetwork network = cluster.network();
        network.setDropRate(drop);
        if (stepsUntil(network, () -> exactlyOneLeader(network)) < 0) {
            return null;
        }
        for (int i = 0; i < SETTLE_STEPS; i++) {
            network.step();
        }
        return cluster;
    }

    private static long percentile(List<Long> values, double p) {
        List<Long> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        int index = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(index, sorted.size() - 1)));
    }

    private record Result(List<Long> samples, int noLeaderToStart, int timedOut, int leadershipLost) {}

    private record Availability(double possiblePercentage, double servedPercentage) {}

    private static void row(String name, double drop, Result result) {
        String dropText = Math.round(drop * 100) + "%";
        if (result.samples().isEmpty()) {
            System.out.printf("| %s | %s | n/a | n/a | n/a | %d | %d | %d |%n",
                    name, dropText, result.noLeaderToStart(), result.timedOut(), result.leadershipLost());
            return;
        }
        System.out.printf("| %s | %s | %d | %d | %d | %d | %d | %d |%n", name, dropText,
                percentile(result.samples(), 50), percentile(result.samples(), 99),
                Collections.max(result.samples()), result.noLeaderToStart(),
                result.timedOut(), result.leadershipLost());
    }

    // ---- the measurements ----

    private static Result coldStart(double drop) {
        List<Long> samples = new ArrayList<>();
        int timedOut = 0;
        for (long seed = 0; seed < SEEDS; seed++) {
            InMemoryNetwork network = new SimulationCluster(seed).network();
            network.setDropRate(drop);
            int steps = stepsUntil(network, () -> exactlyOneLeader(network));
            if (steps >= 0) {
                samples.add((long) steps);
            } else {
                timedOut++;
            }
        }
        return new Result(samples, 0, timedOut, 0);
    }

    private static Result failover(double drop) {
        List<Long> samples = new ArrayList<>();
        int noLeaderToStart = 0;
        int timedOut = 0;
        for (long seed = 0; seed < SEEDS; seed++) {
            SimulationCluster cluster = settledCluster(seed, drop);
            RaftNode leader = cluster == null ? null : singleLeader(cluster.network());
            if (leader == null) {
                noLeaderToStart++;
                continue;
            }
            InMemoryNetwork network = cluster.network();
            cluster.crash(leader.getNodeId());
            int steps = stepsUntil(network, () -> exactlyOneLeader(network));
            if (steps >= 0) {
                samples.add((long) steps);
            } else {
                timedOut++;
            }
        }
        return new Result(samples, noLeaderToStart, timedOut, 0);
    }

    private static Result commitLatency(double drop) {
        List<Long> samples = new ArrayList<>();
        int noLeaderToStart = 0;
        int timedOut = 0;
        int leadershipLost = 0;
        for (long seed = 0; seed < SEEDS; seed++) {
            Random random = new Random(seed);
            SimulationCluster cluster = settledCluster(seed, drop);
            if (cluster == null) {
                noLeaderToStart++;
                continue;
            }
            InMemoryNetwork network = cluster.network();
            for (int i = 0; i < COMMIT_SAMPLES_PER_SEED; i++) {
                // random gap: spreads the samples across the heartbeat cycle
                for (int gap = random.nextInt(60); gap > 0; gap--) {
                    network.step();
                }
                RaftNode leader = singleLeader(network);
                if (leader == null) {
                    noLeaderToStart++;
                    continue;
                }
                CompletableFuture<String> future = leader.submit("cmd-" + i);
                int steps = stepsUntil(network, future::isDone);
                if (steps < 0) {
                    timedOut++;
                } else if (future.isCompletedExceptionally()) {
                    leadershipLost++;
                } else {
                    samples.add((long) steps);
                }
            }
        }
        return new Result(samples, noLeaderToStart, timedOut, leadershipLost);
    }

    private static Availability availability(double drop) {
        long possible = 0;
        long served = 0;
        long total = 0;
        for (long seed = 0; seed < SEEDS; seed++) {
            Random random = new Random(seed);
            SimulationCluster cluster = new SimulationCluster(seed);
            InMemoryNetwork network = cluster.network();
            network.setDropRate(drop);
            for (int step = 0; step < AVAILABILITY_STEPS; step++) {
                cluster.injectFault(random);
                network.step();
                total++;
                List<String> connected = cluster.connectedNodeIds();
                if (connected.size() >= 2) {
                    possible++;
                    if (network.leaders().stream()
                            .anyMatch(leader -> connected.contains(leader.getNodeId()))) {
                        served++;
                    }
                }
            }
        }
        double possiblePercentage = 100.0 * possible / total;
        double servedPercentage = possible == 0 ? 0.0 : 100.0 * served / possible;
        return new Availability(possiblePercentage, servedPercentage);
    }
}