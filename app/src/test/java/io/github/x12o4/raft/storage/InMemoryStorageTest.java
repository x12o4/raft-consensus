package io.github.x12o4.raft.storage;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.github.x12o4.raft.core.LogEntry;

import java.util.ArrayList;
import java.util.List;

public class InMemoryStorageTest {

    @Test
    void freshStorageLoadsDefaultState() {
        InMemoryStorage storage = new InMemoryStorage();

        assertEquals(0, storage.load().currentTerm());
        assertNull(storage.load().votedFor());
        assertEquals(List.of(), storage.load().log());
    }

    @Test
    void saveThenLoadReturnsSavedState() {
        InMemoryStorage storage = new InMemoryStorage();
        PersistentState state = new PersistentState(
            3,
            "node-1",
            List.of(new LogEntry(1, "set x"), new LogEntry(3, "set y")));

        storage.save(state);

        assertEquals(state, storage.load());
    }

    @Test
    void savingCopiesTheLogList() {
        InMemoryStorage storage = new InMemoryStorage();
        LogEntry savedEntry = new LogEntry(1, "set x");
        List<LogEntry> entries = new ArrayList<>(List.of(savedEntry));

        storage.save(new PersistentState(1, "node-1", entries));
        entries.add(new LogEntry(2, "set y"));

        assertEquals(List.of(savedEntry), storage.load().log());
    }

    @Test
    void secondSaveReplacesPreviousState() {
        InMemoryStorage storage = new InMemoryStorage();
        storage.save(new PersistentState(1, "node-1", List.of(new LogEntry(1, "set x"))));
        PersistentState replacement = new PersistentState(
            2,
            "node-2",
            List.of(new LogEntry(2, "set y")));

        storage.save(replacement);

        assertEquals(replacement, storage.load());
    }
}
