package io.github.x12o4.raft.core;

import java.util.HashMap;
import java.util.Map;

public class DeduplicatingStateMachine implements StateMachine {

    private record LastApplied(long sequence, String result) {}

    private final StateMachine inner;
    private final Map<String, LastApplied> lastByClient = new HashMap<>();

    public DeduplicatingStateMachine(StateMachine inner) {
        this.inner = inner;
    }

    public static String format(String clientId, long sequence, String payload) {
        return clientId + ":" + sequence + ":" + payload;
    }

    @Override
    public String apply(String command) {
        String[] parts = command.split(":", 3);
        if (parts.length != 3) {
            return "ERR malformed command";
        }
        long sequence;
        try {
            sequence = Long.parseLong(parts[1]);
        } catch (NumberFormatException e) {
            return "ERR malformed command";
        }
        String clientId = parts[0];
        String payload = parts[2];

        LastApplied last = lastByClient.get(clientId);
        if(last != null && sequence == last.sequence()) {
            return last.result();
        }
        if(last != null && sequence < last.sequence()) {
            return "ERR stale sequence";
        }
        String result = inner.apply(payload);
        lastByClient.put(clientId, new LastApplied(sequence, result));
        return result;
    }
}