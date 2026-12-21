package io.github.x12o4.raft.transport;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import io.github.x12o4.raft.core.NotLeaderException;

class Client {
    private final InMemoryNetwork network;

    Client(InMemoryNetwork network) {
        this.network = network;
    }

    String execute(String command, String startNodeId) throws Exception {
        String target = startNodeId;
        for (int attempt = 0; attempt < 10; attempt++) {
            CompletableFuture<String> future = network.node(target).submit(command);
            for (int i = 0; i < 300 && !future.isDone(); i++) {
                network.step();
            }
            if (!future.isDone()) {
                throw new IllegalStateException("timed out waiting for " + target);
            }
            try {
                return future.get();
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof NotLeaderException nle)) {
                    throw e;                       // some other failure: don't hide it
                }
                String hint = nle.getLeaderHint();
                if (hint != null) {
                    target = hint;                 // go where the node pointed us
                } else {
                    for (int i = 0; i < 50; i++) {
                        network.step();            // give an election time to finish
                    }
                    List<String> ids = network.nodeIds();
                    target = ids.get((ids.indexOf(target) + 1) % ids.size());   // try the next node
                }
            }
        }
        throw new IllegalStateException("gave up after 10 attempts");
    }
}