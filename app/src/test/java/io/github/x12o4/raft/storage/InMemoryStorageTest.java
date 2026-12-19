package io.github.x12o4.raft.storage;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.x12o4.raft.core.LogEntry;
import io.github.x12o4.raft.core.RaftNode;
import io.github.x12o4.raft.core.Role;
import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.transport.FakeTransport;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

public class InMemoryStorageTest {

    @Test
    void freshStorageLoadsDefaultState() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);

        assertEquals(0, storage.load().currentTerm());
        assertNull(storage.load().votedFor());
        assertEquals(List.of(), storage.load().log());
        assertEquals(0, node.getCurrentTerm());
        assertNull(node.getVotedFor());
        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        assertFalse(node.handleAppendEntries(appendRequest(0, 1, 0, List.of())).success());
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

    @Test
    void successfulAppendPersistsAllEntries() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        List<LogEntry> entries = List.of(new LogEntry(1, "a"), new LogEntry(1, "b"));

        AppendEntriesResponse response = node.handleAppendEntries(
            appendRequest(1, 0, 0, entries));

        assertTrue(response.success());
        assertEquals(entries, storage.load().log());
    }

    @Test
    void conflictReplacementPersistsTheNewEntry() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        node.handleAppendEntries(
            appendRequest(1, 0, 0, List.of(new LogEntry(1, "a"), new LogEntry(1, "old"))));

        AppendEntriesResponse response = node.handleAppendEntries(
            appendRequest(2, 1, 1, List.of(new LogEntry(2, "new"))));

        assertTrue(response.success());
        assertEquals(List.of(new LogEntry(1, "a"), new LogEntry(2, "new")), storage.load().log());
    }

    @Test
    void heartbeatLeavesStoredLogUnchanged() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        List<LogEntry> entries = List.of(new LogEntry(1, "a"));
        node.handleAppendEntries(appendRequest(1, 0, 0, entries));
        AppendEntriesResponse response = node.handleAppendEntries(
            appendRequest(1, 1, 1, List.of()));

        assertTrue(response.success());
        assertEquals(entries, storage.load().log());
    }

    @Test
    void rejectedAppendLeavesStorageUnchanged() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        node.handleAppendEntries(appendRequest(1, 0, 0, List.of(new LogEntry(1, "a"))));
        PersistentState storedState = storage.load();

        AppendEntriesResponse response = node.handleAppendEntries(
            appendRequest(1, 2, 1, List.of(new LogEntry(1, "rejected"))));

        assertFalse(response.success());
        assertEquals(storedState, storage.load());
    }

    @Test
    void becomingCandidatePersistsTermAndOwnVote() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);

        assertTrue(node.becomeCandidate());

        assertEquals(new PersistentState(1, "node-1", List.of()), storage.load());
    }

    @Test
    void becomingFollowerAtHigherTermPersistsTermAndClearsVote() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        assertTrue(node.becomeCandidate());

        assertTrue(node.becomeFollower(2));

        assertEquals(new PersistentState(2, null, List.of()), storage.load());
    }

    @Test
    void grantedVotePersistsCandidateId() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);

        assertTrue(node.handleRequestVote(new RequestVoteRequest(1, "candidate", 0, 0)).voteGranted());

        assertEquals(new PersistentState(1, "candidate", List.of()), storage.load());
    }

    @Test
    void refusedVoteLeavesStorageUnchanged() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        assertTrue(node.becomeCandidate());
        PersistentState storedState = storage.load();

        assertFalse(node.handleRequestVote(new RequestVoteRequest(1, "other-candidate", 0, 0)).voteGranted());

        assertEquals(storedState, storage.load());
    }

    @Test
    void proposalByLeaderPersistsNewEntry() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode node = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        assertTrue(node.becomeCandidate());
        assertTrue(node.becomeLeader());

        assertEquals(1, node.propose("command"));

        assertEquals(new PersistentState(1, "node-1", List.of(new LogEntry(1, "command"))),
            storage.load());
    }

    @Test
    void termAndVoteSurviveNodeRestart() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode firstNode = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        assertTrue(firstNode.becomeCandidate());

        RaftNode restartedNode = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);

        assertEquals(1, restartedNode.getCurrentTerm());
        assertEquals("node-1", restartedNode.getVotedFor());
        assertEquals(Role.FOLLOWER, restartedNode.getCurrentRole());
    }

    @Test
    void logSurvivesNodeRestartWithItsEntryTerms() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode firstNode = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        List<LogEntry> entries = List.of(
            new LogEntry(1, "a"),
            new LogEntry(1, "b"),
            new LogEntry(2, "c"));
        assertTrue(firstNode.handleAppendEntries(appendRequest(2, 0, 0, entries)).success());

        RaftNode restartedNode = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);

        assertEquals(2, restartedNode.getCurrentTerm());
        for (int i = 0; i < entries.size(); i++) {
            LogEntry entry = entries.get(i);
            AppendEntriesResponse response = restartedNode.handleAppendEntries(
                appendRequest(2, i + 1, entry.term(), List.of()));
            assertTrue(response.success());
        }
    }

    @Test
    void restartedNodeDoesNotGrantAnotherVoteInTheSameTerm() {
        InMemoryStorage storage = new InMemoryStorage();
        RaftNode firstNode = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        RequestVoteRequest voteForDef = new RequestVoteRequest(1, "def", 0, 0);
        assertTrue(firstNode.handleRequestVote(voteForDef).voteGranted());

        RaftNode restartedNode = new RaftNode("node-1", Set.of(), new FakeTransport(), () -> 5, storage);
        PersistentState storedState = storage.load();

        assertFalse(restartedNode.handleRequestVote(
            new RequestVoteRequest(1, "ghi", 0, 0)).voteGranted());
        assertEquals(storedState, storage.load());
        assertTrue(restartedNode.handleRequestVote(voteForDef).voteGranted());
    }

    private static AppendEntriesRequest appendRequest(
            int term, int prevLogIndex, int prevLogTerm, List<LogEntry> entries) {
        return new AppendEntriesRequest(term, "leader", prevLogIndex, prevLogTerm, entries, 0);
    }
}
