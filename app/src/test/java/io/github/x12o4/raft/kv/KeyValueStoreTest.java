package io.github.x12o4.raft.kv;

import org.junit.jupiter.api.Test;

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
}
