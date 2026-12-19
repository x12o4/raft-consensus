package io.github.x12o4.raft.storage;

import io.github.x12o4.raft.core.LogEntry;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Arrays;
import java.util.List;

public class FileStorageTest {

    @Test
    void missingFileLoadsDefaultState(@TempDir Path dir) {
        FileStorage storage = new FileStorage(dir.resolve("state"));
        assertEquals(0, storage.load().currentTerm());
        assertEquals(null, storage.load().votedFor());
        assertEquals(0, storage.load().log().size());
    }

    @Test
    void saveThenLoadReturnsSavedState(@TempDir Path dir) {
        FileStorage storage = new FileStorage(dir.resolve("state"));
        PersistentState state = new PersistentState(3, "node-1", List.of());
        storage.save(state);
        assertEquals(state, storage.load()); 
    }

    @Test
    void commandWithTabsNewlinesAndNonAsciiTextRoundTrips(@TempDir Path dir) {
        FileStorage storage = new FileStorage(dir.resolve("state"));
        PersistentState state = new PersistentState(
            3,
            "node-1",
            List.of(new LogEntry(2, "a\tb\nc é")));

        storage.save(state);

        assertEquals(state, storage.load());
    }

    @Test 
    void nullVote(@TempDir Path dir) {
        FileStorage storage = new FileStorage(dir.resolve("state"));
        PersistentState state = new PersistentState(3, null, List.of());
        storage.save(state);
        assertEquals(state, storage.load());
    }

    @Test
    void processRestartCheck(@TempDir Path dir) {
        Path file = dir.resolve("state");
        PersistentState state = new PersistentState(3, "node-1", List.of(new LogEntry(2, "a\tb\nc é")));

        new FileStorage(file).save(state);

        assertEquals(state, new FileStorage(file).load());
    }

    @Test
    void secondSaveOverwritesFirst(@TempDir Path dir) {
        FileStorage storage = new FileStorage(dir.resolve("state"));
        PersistentState state1 = new PersistentState(3, "node-1", List.of());
        PersistentState state2 = new PersistentState(4, "node-2", List.of(new LogEntry(4, "set x")));
        storage.save(state1);
        storage.save(state2);
        assertEquals(state2, storage.load());
    }

    @Test
    void truncatedFileThrows(@TempDir Path dir) throws IOException {
        Path file = dir.resolve("state");
        FileStorage storage = new FileStorage(file);
        storage.save(new PersistentState(3, "node-1", List.of(new LogEntry(2, "command"))));
        byte[] validFile = Files.readAllBytes(file);
        Files.write(file, Arrays.copyOf(validFile, validFile.length - 2));

        assertThrows(UncheckedIOException.class, storage::load);
    }

    @Test
    void unknownFileVersionThrows(@TempDir Path dir) throws IOException {
        Path file = dir.resolve("state");
        Files.write(file, ByteBuffer.allocate(13)
            .putInt(99)
            .putInt(1)
            .put((byte) 0)
            .putInt(0)
            .array());
        FileStorage storage = new FileStorage(file);

        assertThrows(UncheckedIOException.class, storage::load);
    }

    @Test
    void noLeftoverDir(@TempDir Path dir) {
        FileStorage storage = new FileStorage(dir.resolve("state"));
        PersistentState state = new PersistentState(3, "node-1", List.of());
        storage.save(state);
        assertEquals(1, dir.toFile().listFiles().length);
    }
}

