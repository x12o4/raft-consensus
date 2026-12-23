package io.github.x12o4.raft.kv;

import org.junit.jupiter.api.Test;

import io.github.x12o4.raft.core.DeduplicatingStateMachine;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class KeyValueStoreTest {

    @Test
    void setThenGetReturnsStoredValue() {
        KeyValueStore store = new KeyValueStore();

        assertEquals("OK", store.apply("SET greeting hello"));
        assertEquals("hello", store.apply("GET greeting"));
    }

    @Test
    void setOverwritesExistingValue() {
        KeyValueStore store = new KeyValueStore();

        store.apply("SET greeting hello");
        store.apply("SET greeting goodbye");

        assertEquals("goodbye", store.apply("GET greeting"));
    }
    @Test
    void deleteThenGetReturnsNotFound() {
        KeyValueStore store = new KeyValueStore();
        store.apply("SET greeting hello");

        assertEquals("OK", store.apply("DEL greeting"));
        assertEquals("NOT_FOUND", store.apply("GET greeting"));
    }

    @Test
    void getMissingKeyReturnsNotFound() {
        KeyValueStore store = new KeyValueStore();

        assertEquals("NOT_FOUND", store.apply("GET missing"));
    }

    @Test
    void setSupportsValuesContainingSpaces() {
        KeyValueStore store = new KeyValueStore();

        assertEquals("OK", store.apply("SET greeting hello world"));
        assertEquals("hello world", store.apply("GET greeting"));
    }

    @Test
    void setWithoutValueReturnsErrorAndDoesNotStoreKey() {
        KeyValueStore store = new KeyValueStore();

        assertEquals("ERR usage: SET key value", store.apply("SET x"));
        assertEquals("NOT_FOUND", store.apply("GET x"));
    }

    @Test
    void getWithoutKeyReturnsError() {
        KeyValueStore store = new KeyValueStore();

        assertEquals("ERR usage: GET key", store.apply("GET"));
    }

    @Test
    void unknownCommandReturnsError() {
        KeyValueStore store = new KeyValueStore();

        assertEquals("ERR unknown command", store.apply("INVALID"));
    }

    @Test
    void sameTaggedCommandAppliesOnceAndReturnsSameResult() {
        int[] count = {0};
        DeduplicatingStateMachine machine = new DeduplicatingStateMachine(command -> {
            count[0]++;
            return "result" + count[0];
        });
        String command = DeduplicatingStateMachine.format("client-1", 1, "SET x 1");

        String first = machine.apply(command);
        String second = machine.apply(command);

        assertEquals("result1", first);
        assertEquals("result1", second);
        assertEquals(1, count[0]);
    }

    @Test
    void differentClientSameSequenceAppliesForBoth() {
        int[] count = {0};
        DeduplicatingStateMachine machine = new DeduplicatingStateMachine(command -> {
            count[0]++;
            return "result" + count[0];
        });
        String command1 = DeduplicatingStateMachine.format("client-1", 1, "SET x 1");
        String command2 = DeduplicatingStateMachine.format("client-2", 1, "SET x 2");

        String first = machine.apply(command1);
        String second = machine.apply(command2);

        assertEquals("result1", first);
        assertEquals("result2", second);
        assertEquals(2, count[0]);
    }

    @Test
    void increasingSequenceAppliesForSameClient() {
        int[] count = {0};
        DeduplicatingStateMachine machine = new DeduplicatingStateMachine(command -> {
            count[0]++;
            return "result" + count[0];
        });
        String command1 = DeduplicatingStateMachine.format("client-1", 1, "SET x 1");
        String command2 = DeduplicatingStateMachine.format("client-1", 2, "SET x 2");

        String first = machine.apply(command1);
        String second = machine.apply(command2);

        assertEquals("result1", first);
        assertEquals("result2", second);
        assertEquals(2, count[0]);
    }

    @Test
    void lowerSequenceReturnsErrorForSameClient() {
        int[] count = {0};
        DeduplicatingStateMachine machine = new DeduplicatingStateMachine(command -> {
            count[0]++;
            return "result" + count[0];
        });
        String command1 = DeduplicatingStateMachine.format("client-1", 2, "SET x 2");
        String command2 = DeduplicatingStateMachine.format("client-1", 1, "SET x 1");

        String first = machine.apply(command1);
        String second = machine.apply(command2);

        assertEquals("result1", first);
        assertEquals("ERR stale sequence", second);
        assertEquals(1, count[0]);
    }

    @Test
    void malformedCommandReturnsError() {
        int[] count = {0};
        DeduplicatingStateMachine machine = new DeduplicatingStateMachine(command -> {
            count[0]++;
            return "result";
        });

        assertEquals("ERR malformed command", machine.apply("client-1:1"));
        assertEquals("ERR malformed command", machine.apply("client-1:not-a-number:payload"));
        assertEquals(0, count[0]);
        assertEquals("ERR malformed command", machine.apply("hello"));
    }

    @Test
    void payloadWithColonsIsPassedThrough() {
        String[] seen = {null};
        DeduplicatingStateMachine machine = new DeduplicatingStateMachine(command -> {
            seen[0] = command;
            return "ok";
        });
        machine.apply(DeduplicatingStateMachine.format("client-1", 1, "SET x value:with:colons"));
        assertEquals("SET x value:with:colons", seen[0]);
    }
}
