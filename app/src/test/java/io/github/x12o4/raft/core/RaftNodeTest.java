package io.github.x12o4.raft.core;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;
import io.github.x12o4.raft.kv.KeyValueStore;
import io.github.x12o4.raft.storage.InMemoryStorage;
import io.github.x12o4.raft.transport.FakeTransport;
import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.transport.InMemoryNetwork;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;


class RaftNodeTest {
    @Test
    void candidateCanStartAnotherElectionAfterTimeout() {
        RaftNode node = new RaftNode("node-1");

        assertTrue(node.becomeCandidate());
        assertTrue(node.becomeCandidate());
        assertEquals(2, node.getCurrentTerm());
        assertTrue(node.becomeLeader());
    }

    @Test
    void leaderCannotStartAnElection() {
        RaftNode node = new RaftNode("node-1");

        assertTrue(node.becomeCandidate());
        assertTrue(node.becomeLeader());

        assertFalse(node.becomeCandidate());
    }

    @Test 
    void returnCorrectID() {
        RaftNode node = new RaftNode("abc");
        assertEquals("abc", node.getNodeId());
    }

    @Test
    void returnCorrectTerm() {
        RaftNode node = new RaftNode("abc");
        assertEquals(0, node.getCurrentTerm());
        node.becomeCandidate();
        assertEquals(1, node.getCurrentTerm());
    }

    @Test
    void returnCorrectVotedFor() {
        RaftNode node = new RaftNode("abc");
        assertNull(node.getVotedFor());
        node.becomeCandidate();
        assertEquals("abc", node.getVotedFor());
    }

    @Test
    void returnCorrectRole() {
        RaftNode node = new RaftNode("abc");
        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        node.becomeCandidate();
        assertEquals(Role.CANDIDATE, node.getCurrentRole());
        node.becomeLeader();
        assertEquals(Role.LEADER, node.getCurrentRole());
    }

    @Test
    void freshNodeHasNoKnownLeader() {
        RaftNode node = new RaftNode("abc");

        assertNull(node.getCurrentLeaderId());
    }

    @Test
    void validAppendEntriesRecordsLeaderId() {
        RaftNode node = new RaftNode("abc");

        AppendEntriesResponse response = node.handleAppendEntries(
                appendRequest(1, 0, 0, List.of(), 0));

        assertTrue(response.success());
        assertEquals("leader", node.getCurrentLeaderId());
    }

    @Test
    void staleAppendEntriesDoesNotRecordLeaderId() {
        RaftNode node = new RaftNode("abc");
        node.becomeFollower(1);

        AppendEntriesResponse response = node.handleAppendEntries(
                appendRequest(0, 0, 0, List.of(), 0));

        assertFalse(response.success());
        assertNull(node.getCurrentLeaderId());
    }

    @Test
    void becomingCandidateClearsKnownLeaderId() {
        RaftNode node = new RaftNode("abc");
        node.handleAppendEntries(appendRequest(1, 0, 0, List.of(), 0));
        assertEquals("leader", node.getCurrentLeaderId());

        assertTrue(node.becomeCandidate());

        assertNull(node.getCurrentLeaderId());
    }

    @Test
    void becomingFollowerAtHigherTermClearsKnownLeaderId() {
        RaftNode node = new RaftNode("abc");
        node.handleAppendEntries(appendRequest(1, 0, 0, List.of(), 0));
        assertEquals("leader", node.getCurrentLeaderId());

        assertTrue(node.becomeFollower(node.getCurrentTerm() + 1));

        assertNull(node.getCurrentLeaderId());
    }

    @Test 
    void followerCannotBecomeLeader() {
        RaftNode node = new RaftNode("abc");
        node.becomeFollower(1);
        assertFalse(node.becomeLeader());
    }

    @Test 
    void becomeFollower() {
        RaftNode node = new RaftNode("abc");
        node.becomeCandidate();
        assertTrue(node.becomeFollower(2));
        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        assertEquals(2, node.getCurrentTerm());
        assertNull(node.getVotedFor());
    }

    @Test 
    void sameTerm() {
        RaftNode node = new RaftNode("abc");
        node.becomeCandidate();
        node.becomeFollower(node.getCurrentTerm());
        assertEquals(node.getNodeId(), node.getVotedFor());
        assertEquals("abc", node.getVotedFor());
        assertEquals(Role.FOLLOWER, node.getCurrentRole());
    }

    @Test 
    void lowerTerm() {
        RaftNode node = new RaftNode("abc");
        node.becomeCandidate();
        assertFalse(node.becomeFollower(node.getCurrentTerm() - 1));
        assertEquals(Role.CANDIDATE, node.getCurrentRole());
    }

    @Test 
    void leaderChangesOnHigherTerm() {
        RaftNode node = new RaftNode("abc");
        node.becomeCandidate();
        node.becomeLeader();
        assertTrue(node.becomeFollower(node.getCurrentTerm() + 1));
        assertEquals(Role.FOLLOWER, node.getCurrentRole());
    }

    @Test
    void higherTermRequestMakesNodeStepDownAndGrantVote() {
        RaftNode node = new RaftNode("abc");
        RequestVoteResponse response = node.handleRequestVote(new RequestVoteRequest(10, "def", 0, 0));

        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        assertEquals(10, node.getCurrentTerm());
        assertEquals(10, response.term());
        assertTrue(response.voteGranted());
        assertEquals("def", node.getVotedFor());
    }

    @Test
    void lowerTermRequestIsRefused() {
        RaftNode node = new RaftNode("abc");
        node.becomeCandidate(); // term 1, voted for itself

        RequestVoteResponse response = node.handleRequestVote(new RequestVoteRequest(0, "def", 0, 0));

        assertFalse(response.voteGranted());
        assertEquals(1, response.term());
        assertEquals(Role.CANDIDATE, node.getCurrentRole());
        assertEquals("abc", node.getVotedFor());
    }

    @Test
    void secondCandidateInSameTermIsRefused() {
        RaftNode node = new RaftNode("abc");

        assertTrue(node.handleRequestVote(new RequestVoteRequest(1, "def", 0, 0)).voteGranted());
        assertFalse(node.handleRequestVote(new RequestVoteRequest(1, "ghi", 0, 0)).voteGranted());
        assertEquals("def", node.getVotedFor());
    }

    @Test
    void sameCandidateAskingTwiceIsGrantedBothTimes() {
        RaftNode node = new RaftNode("abc");
        RequestVoteRequest request = new RequestVoteRequest(1, "def", 0, 0);

        assertTrue(node.handleRequestVote(request).voteGranted());
        assertTrue(node.handleRequestVote(request).voteGranted());
    }

    @Test
    void majoritySizeIsCalculatedCorrectly() {
        assertEquals(1, new RaftNode("abc").majoritySize());
        assertEquals(2, new RaftNode("abc", Set.of("def")).majoritySize());
        assertEquals(2, new RaftNode("abc", Set.of("def", "ghi")).majoritySize());
        assertEquals(3, new RaftNode("abc", Set.of("def", "ghi", "jkl")).majoritySize());
        assertEquals(3, new RaftNode("abc", Set.of("def", "ghi", "jkl", "mno")).majoritySize());
    }
    @Test
    void twoNodeClusterElection() {
        RaftNode node1 = new RaftNode("abc", Set.of("def"));
        RaftNode node2 = new RaftNode("def", Set.of("abc"));

        assertTrue(node1.becomeCandidate());
        RequestVoteResponse response = node2.handleRequestVote(new RequestVoteRequest(node1.getCurrentTerm(), node1.getNodeId(), 0, 0));
        assertEquals(Role.CANDIDATE, node1.getCurrentRole());
        node1.handleRequestVoteResponse(response, "def");
        assertEquals(Role.LEADER, node1.getCurrentRole());

    }

    @Test 
    void fourNodeClusterElection() {
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi", "jkl"));
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi", "jkl"));
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def", "jkl"));
        RaftNode node4 = new RaftNode("jkl", Set.of("abc", "def", "ghi"));

        assertTrue(node1.becomeCandidate());
        RequestVoteResponse response2 = node2.handleRequestVote(new RequestVoteRequest(node1.getCurrentTerm(), node1.getNodeId(), 0, 0));
        node1.handleRequestVoteResponse(response2, "def");
        assertEquals(Role.CANDIDATE, node1.getCurrentRole());
        RequestVoteResponse response3 = node3.handleRequestVote(new RequestVoteRequest(node1.getCurrentTerm(), node1.getNodeId(), 0, 0));
        node1.handleRequestVoteResponse(response3, "ghi");
        assertEquals(Role.LEADER, node1.getCurrentRole());
        RequestVoteResponse response4 = node4.handleRequestVote(new RequestVoteRequest(node1.getCurrentTerm(), node1.getNodeId(), 0, 0));
        node1.handleRequestVoteResponse(response4, "jkl");
        assertEquals(Role.LEADER, node1.getCurrentRole());
    }

    @Test 
    void refusedVoteDoesntCount() {
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"));
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"));

        assertTrue(node1.becomeCandidate());
        assertTrue(node2.handleRequestVote(new RequestVoteRequest(node1.getCurrentTerm(), "ghi", 0, 0)).voteGranted());

        RequestVoteResponse refusedResponse = node2.handleRequestVote(
                new RequestVoteRequest(node1.getCurrentTerm(), node1.getNodeId(), 0, 0));
        assertFalse(refusedResponse.voteGranted());
        node1.handleRequestVoteResponse(refusedResponse, "def");
        assertEquals(Role.CANDIDATE, node1.getCurrentRole());
    }

    @Test
    void higherTermResponseMakesNodeStepDown() {
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"));
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"));

        assertTrue(node1.becomeCandidate());
        assertTrue(node2.handleRequestVote(new RequestVoteRequest(node1.getCurrentTerm(), "ghi", 0, 0)).voteGranted());

        RequestVoteResponse higherTermResponse = new RequestVoteResponse(node1.getCurrentTerm() + 1, false);
        node1.handleRequestVoteResponse(higherTermResponse, "def");
        assertEquals(Role.FOLLOWER, node1.getCurrentRole());
        assertNull(node1.getVotedFor());
    }

    @Test
    void lowerTermResponseIsIgnored() {
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"));
        assertTrue(node1.becomeCandidate());
        RequestVoteResponse lowerTermResponse = new RequestVoteResponse(node1.getCurrentTerm() - 1, true);
        node1.handleRequestVoteResponse(lowerTermResponse, "def");
        assertEquals(Role.CANDIDATE, node1.getCurrentRole());
    }

    @Test 
    void fiveClusterSameVoter() {
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi", "jkl", "mno"));
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi", "jkl", "mno"));
        RaftNode node4 = new RaftNode("jkl", Set.of("abc", "def", "ghi", "mno"));
        RaftNode node5 = new RaftNode("mno", Set.of("abc", "def", "ghi", "jkl"));

        assertTrue(node1.becomeCandidate());
        RequestVoteResponse response2 = node2.handleRequestVote(new RequestVoteRequest(node1.getCurrentTerm(), node1.getNodeId(), 0, 0));
        node1.handleRequestVoteResponse(response2, "def");
        assertEquals(Role.CANDIDATE, node1.getCurrentRole());
        node1.handleRequestVoteResponse(response2, "def");
        assertEquals(Role.CANDIDATE, node1.getCurrentRole());
        RequestVoteResponse response4 = node4.handleRequestVote(new RequestVoteRequest(node1.getCurrentTerm(), node1.getNodeId(), 0, 0));
        node1.handleRequestVoteResponse(response4, "jkl");
        assertEquals(Role.LEADER, node1.getCurrentRole());
        RequestVoteResponse response5 = node5.handleRequestVote(new RequestVoteRequest(node1.getCurrentTerm(), node1.getNodeId(), 0, 0));
        node1.handleRequestVoteResponse(response5, "mno");
        assertEquals(Role.LEADER, node1.getCurrentRole());
    }

    @Test
    void leaderStepsDownOnHigherTermResponse() {
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"));
        node1.becomeCandidate();
        node1.becomeLeader();
        assertEquals(Role.LEADER, node1.getCurrentRole());
        RequestVoteResponse higherTermResponse = new RequestVoteResponse(node1.getCurrentTerm() + 1, false);
        node1.handleRequestVoteResponse(higherTermResponse, "def");
        assertEquals(Role.FOLLOWER, node1.getCurrentRole());
    }

    private static void tick(RaftNode node, int times) {
    for (int i = 0; i < times; i++) {
        node.tick();
    }
}

    @Test
    void noElectionBeforeTimeout() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);

        tick(node, 4);

        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        assertEquals(0, node.getCurrentTerm());
        assertTrue(transport.sentRequests.isEmpty());
    }

    @Test
    void electionStartsOnTimeoutAndAsksEveryPeer() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);

        tick(node, 5);

        assertEquals(Role.CANDIDATE, node.getCurrentRole());
        assertEquals(1, node.getCurrentTerm());
        assertEquals(2, transport.sentRequests.size());

        Set<String> recipients = new HashSet<>();
        for (FakeTransport.SentRequest sent : transport.sentRequests) {
            recipients.add(sent.peerId());
            assertEquals(new RequestVoteRequest(1, "abc", 0, 0), sent.request());
        }
        assertEquals(Set.of("def", "ghi"), recipients);
    }

    @Test
    void leaderNeverStartsAnElectionOnTick() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);
        node.becomeCandidate();
        node.becomeLeader();

        tick(node, 50);

        assertEquals(Role.LEADER, node.getCurrentRole());
        assertEquals(1, node.getCurrentTerm());
        assertTrue(transport.sentRequests.isEmpty());
    }

    @Test
    void grantingAVoteResetsTheElectionTimer() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);

        tick(node, 4);
        assertTrue(node.handleRequestVote(new RequestVoteRequest(1, "def", 0, 0)).voteGranted());

        tick(node, 4); // 4 ticks since the grant, so no election yet
        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        assertTrue(transport.sentRequests.isEmpty());

        tick(node, 1); // 5th tick since the grant
        assertEquals(Role.CANDIDATE, node.getCurrentRole());
        assertEquals(2, node.getCurrentTerm());
    }

    @Test
    void candidateStartsNewElectionAfterAnotherTimeout() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);

        tick(node, 5);
        assertEquals(1, node.getCurrentTerm());
        assertEquals(2, transport.sentRequests.size());

        tick(node, 4); // not yet
        assertEquals(1, node.getCurrentTerm());
        assertEquals(2, transport.sentRequests.size());

        tick(node, 1); // second timeout
        assertEquals(Role.CANDIDATE, node.getCurrentRole());
        assertEquals(2, node.getCurrentTerm());
        assertEquals(4, transport.sentRequests.size());
        for (FakeTransport.SentRequest sent : transport.sentRequests.subList(2, 4)) {
            assertEquals(2, sent.request().term());
        }
    }

    @Test 
    void handleAppendEntriesLowerTermEntry() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        node.becomeLeader();
        AppendEntriesResponse response = node.handleAppendEntries(new AppendEntriesRequest(node.getCurrentTerm() - 1, "def", 0, 0, List.of(), 0));
        assertEquals(node.getCurrentTerm(), response.term());
        assertFalse(response.success());
        assertEquals(Role.LEADER, node.getCurrentRole());
    }

    @Test 
    void handleAppendEntriesSameTermEntry() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        AppendEntriesResponse response = node.handleAppendEntries(new AppendEntriesRequest(node.getCurrentTerm(), "def", 0, 0, List.of(), 0));
        assertEquals(node.getCurrentTerm(), response.term());
        assertTrue(response.success());
        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        assertEquals("abc", node.getVotedFor());
        assertEquals(1, node.getCurrentTerm());
    }
    @Test 
    void handleAppendEntriesHigherTermEntry() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        node.becomeLeader();
        AppendEntriesResponse response = node.handleAppendEntries(new AppendEntriesRequest(node.getCurrentTerm() + 1, "def", 0, 0, List.of(), 0));
        assertEquals(node.getCurrentTerm(), response.term());
        assertTrue(response.success());
        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        assertEquals(2, node.getCurrentTerm());
        assertNull(node.getVotedFor());
    }

    @Test 
    void heartbeatResetsTimer() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);

        tick(node, 4);
        node.handleAppendEntries(new AppendEntriesRequest(1, "def", 0, 0, List.of(), 0));

        tick(node, 4); // 4 ticks since the heartbeat, so no election yet
        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        assertTrue(transport.sentRequests.isEmpty());

        tick(node, 1); // 5th tick since the heartbeat
        assertEquals(Role.CANDIDATE, node.getCurrentRole());
        assertEquals(2, node.getCurrentTerm());
    }

    @Test 
    void rejectedHeartbeatDoesNotResetTimer() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);
        node.becomeFollower(1);
        tick(node, 4);
        node.handleAppendEntries(new AppendEntriesRequest(0, "def", 0, 0, List.of(), 0));

        tick(node, 1); // 5th tick since the rejected heartbeat
        assertEquals(Role.CANDIDATE, node.getCurrentRole());
        assertEquals(2, node.getCurrentTerm());
    }

    @Test
    void newLeaderSendsImmediateHeartbeatToEveryPeer() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);

        node.becomeCandidate();
        node.becomeLeader();

        assertEquals(2, transport.sentAppendEntries.size());
        Set<String> recipients = new HashSet<>();
        for (FakeTransport.SentAppendEntries sent : transport.sentAppendEntries) {
            recipients.add(sent.peerId());
            assertEquals(new AppendEntriesRequest(1, "abc", 0, 0, List.of(), 0), sent.request());
        }
        assertEquals(Set.of("def", "ghi"), recipients);
    }

    @Test
    void leaderSendsHeartbeatEveryInterval() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);
        node.becomeCandidate();
        node.becomeLeader(); // 2 messages sent immediately

        tick(node, RaftNode.HEARTBEAT_INTERVAL - 1);
        assertEquals(2, transport.sentAppendEntries.size());

        tick(node, 1);
        assertEquals(4, transport.sentAppendEntries.size());

        tick(node, RaftNode.HEARTBEAT_INTERVAL - 1);
        assertEquals(4, transport.sentAppendEntries.size());

        tick(node, 1);
        assertEquals(6, transport.sentAppendEntries.size());
    }

    @Test
    void leaderNeverSendsVoteRequests() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);
        node.becomeCandidate();
        node.becomeLeader();

        tick(node, 200);

        assertEquals(Role.LEADER, node.getCurrentRole());
        assertTrue(transport.sentRequests.isEmpty());
    }

    @Test
    void followerNeverSendsHeartbeats() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 1000);

        tick(node, 200);

        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        assertTrue(transport.sentAppendEntries.isEmpty());
    }

    @Test
    void candidateNeverSendsHeartbeats() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);

        tick(node, 40); // keeps timing out and re-electing, never wins

        assertEquals(Role.CANDIDATE, node.getCurrentRole());
        assertTrue(transport.sentAppendEntries.isEmpty());
    }

    @Test
    void handleAppendEntriesResponseHigherTerm() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        node.becomeLeader();
        AppendEntriesResponse response = new AppendEntriesResponse(node.getCurrentTerm() + 1, false, 0);
        node.handleAppendEntriesResponse(response, "def");
        assertEquals(Role.FOLLOWER, node.getCurrentRole());
        assertEquals(node.getCurrentTerm(), response.term());
        assertNull(node.getVotedFor());
    }

    @Test
    void sameTermAppendEntriesResponseDoesNotChangeRole() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        node.becomeLeader();
        AppendEntriesResponse response = new AppendEntriesResponse(node.getCurrentTerm(), true, 0);
        node.handleAppendEntriesResponse(response, "def");
        assertEquals(Role.LEADER, node.getCurrentRole());
        assertEquals(node.getCurrentTerm(), response.term());
    }

    @Test
    void lowerTermAppendEntriesResponseDoesNotChangeRole() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        node.becomeCandidate();
        node.becomeLeader();
        AppendEntriesResponse response = new AppendEntriesResponse(node.getCurrentTerm() - 1, true, 0);
        node.handleAppendEntriesResponse(response, "def");
        assertEquals(Role.LEADER, node.getCurrentRole());
    }

    @Test
void threeNodesElectOneLeaderAndKeepIt() {
        InMemoryNetwork network = new InMemoryNetwork();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"), () -> 100);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"), () -> 150);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"), () -> 200);
        network.register(node1);
        network.register(node2);
        network.register(node3);

        for (int i = 0; i < 100; i++) {
            network.step();
        }

        List<RaftNode> leaders = network.leaders();
        assertEquals(1, leaders.size());
        assertEquals("abc", leaders.get(0).getNodeId());
        assertEquals(Role.FOLLOWER, node2.getCurrentRole());
        assertEquals(Role.FOLLOWER, node3.getCurrentRole());
        assertEquals(1, node2.getCurrentTerm());
        assertEquals("abc", node2.getVotedFor());

        for (int i = 0; i < 300; i++) {
            network.step();
        }

        assertEquals(1, network.leaders().size());
        assertEquals("abc", network.leaders().get(0).getNodeId());
        assertEquals(1, node1.getCurrentTerm());
    }

    @Test
    void failoverCluster() {
        InMemoryNetwork network = new InMemoryNetwork();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"), () -> 100);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"), () -> 150);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"), () -> 200);
        network.register(node1);
        network.register(node2);
        network.register(node3);

        for (int i = 0; i < 100; i++) {
            network.step();
        }

        assertEquals(1, network.leaders().size());
        assertEquals("abc", network.leaders().get(0).getNodeId());

        network.disconnect("abc");

        for (int i = 0; i < 200; i++) {
            network.step();
        }

        assertEquals(2, network.leaders().size());
        assertEquals(Role.LEADER, node1.getCurrentRole());
        assertEquals(Role.LEADER, node2.getCurrentRole());
        assertEquals(Role.FOLLOWER, node3.getCurrentRole());
        assertEquals("def", node3.getVotedFor());

        network.reconnect("abc");

        for (int i = 0; i < 100; i++) {
            network.step();
        }

        assertEquals(Role.FOLLOWER, node1.getCurrentRole());
        assertEquals(1, network.leaders().size());
        assertEquals("def", network.leaders().get(0).getNodeId());
    }

    
    @Test
    void threeEntryLog() {
        RaftNode node = new RaftNode("abc");
        node.appendEntry(new LogEntry(1, "a"));
        node.appendEntry(new LogEntry(1, "b"));
        node.appendEntry(new LogEntry(2, "c"));
        assertEquals(3, node.lastLogIndex());;
        assertEquals(2, node.lastLogTerm());
        assertEquals(1, node.termAt(1));
        assertEquals(2, node.termAt(3));
        assertEquals(0, node.termAt(0));
    }

    private static AppendEntriesRequest appendRequest(int term, int prevLogIndex, int prevLogTerm,
                                                  List<LogEntry> entries, int leaderCommit) {
    return new AppendEntriesRequest(term, "leader", prevLogIndex, prevLogTerm, entries, leaderCommit);
}

        @Test
        void appendsFirstEntriesToEmptyLog() {
            RaftNode node = new RaftNode("abc");
            AppendEntriesResponse response = node.handleAppendEntries(
                    appendRequest(1, 0, 0, List.of(new LogEntry(1, "a"), new LogEntry(1, "b")), 0));

            assertTrue(response.success());
            assertEquals(2, node.lastLogIndex());
            assertEquals(1, node.lastLogTerm());
        }

        @Test
        void appendsAfterExistingEntries() {
            RaftNode node = new RaftNode("abc");
            node.appendEntry(new LogEntry(1, "a"));
            node.appendEntry(new LogEntry(1, "b"));

            AppendEntriesResponse response = node.handleAppendEntries(
                    appendRequest(1, 2, 1, List.of(new LogEntry(1, "c")), 0));

            assertTrue(response.success());
            assertEquals(3, node.lastLogIndex());
        }

        @Test
        void rejectsWhenPrevLogIndexIsBeyondTheEnd() {
            RaftNode node = new RaftNode("abc");
            node.appendEntry(new LogEntry(1, "a"));

            AppendEntriesResponse response = node.handleAppendEntries(
                    appendRequest(1, 3, 1, List.of(new LogEntry(1, "x")), 0));

            assertFalse(response.success());
            assertEquals(1, response.matchIndex());
            assertEquals(1, node.lastLogIndex());
        }

        @Test
        void rejectsWhenPrevLogTermDiffers() {
            RaftNode node = new RaftNode("abc");
            node.appendEntry(new LogEntry(1, "a"));
            node.appendEntry(new LogEntry(1, "b"));

            AppendEntriesResponse response = node.handleAppendEntries(
                    appendRequest(2, 2, 2, List.of(new LogEntry(2, "x")), 0));

            assertFalse(response.success());
            assertEquals(1, response.matchIndex());
            assertEquals(2, node.lastLogIndex());
            assertEquals(1, node.termAt(2));
        }

        @Test
        void conflictingEntryIsReplacedTogetherWithEverythingAfterIt() {
            RaftNode node = new RaftNode("abc");
            node.appendEntry(new LogEntry(1, "a"));
            node.appendEntry(new LogEntry(1, "b"));
            node.appendEntry(new LogEntry(1, "c")); // stale tail

            AppendEntriesResponse response = node.handleAppendEntries(
                    appendRequest(2, 1, 1, List.of(new LogEntry(2, "x")), 0));

            assertTrue(response.success());
            assertEquals(2, node.lastLogIndex());
            assertEquals(1, node.termAt(1));
            assertEquals(2, node.termAt(2));
        }

        @Test
        void duplicateRequestLeavesLogUnchanged() {
            RaftNode node = new RaftNode("abc");
            AppendEntriesRequest request = appendRequest(1, 0, 0, List.of(new LogEntry(1, "a"), new LogEntry(1, "b")), 0);

            assertTrue(node.handleAppendEntries(request).success());
            assertTrue(node.handleAppendEntries(request).success());

            assertEquals(2, node.lastLogIndex());
        }

        @Test
        void oldShorterRequestDoesNotTruncateNewerEntries() {
            RaftNode node = new RaftNode("abc");
            node.appendEntry(new LogEntry(1, "a"));
            node.appendEntry(new LogEntry(1, "b"));
            node.appendEntry(new LogEntry(1, "c"));

            AppendEntriesResponse response = node.handleAppendEntries(
                    appendRequest(1, 0, 0, List.of(new LogEntry(1, "a"), new LogEntry(1, "b")), 0));

            assertTrue(response.success());
            assertEquals(3, node.lastLogIndex());
        }

        @Test
        void commitIndexFollowsLeaderCommit() {
            RaftNode node = new RaftNode("abc");
            node.handleAppendEntries(appendRequest(1, 0, 0, List.of(new LogEntry(1, "a"), new LogEntry(1, "b")), 2));

            assertEquals(2, node.getCommitIndex());
        }

        @Test
        void followerAppliesOnlyEntriesCoveredByLeaderCommit() {
            RaftNode node = new RaftNode("abc");

            node.handleAppendEntries(appendRequest(1, 0, 0, List.of(
                    new LogEntry(1, "a"),
                    new LogEntry(1, "b"),
                    new LogEntry(1, "c")), 2));

            assertEquals(2, node.getCommitIndex());
            assertEquals(List.of("a", "b"), node.applied);
        }

        @Test
        void commitIndexIsCappedAtLastNewEntry() {
            RaftNode node = new RaftNode("abc");
            node.handleAppendEntries(appendRequest(1, 0, 0, List.of(new LogEntry(1, "a"), new LogEntry(1, "b")), 5));

            assertEquals(2, node.getCommitIndex());
        }

        @Test
        void commitIndexNeverGoesBackwards() {
            RaftNode node = new RaftNode("abc");
            node.handleAppendEntries(appendRequest(1, 0, 0, List.of(new LogEntry(1, "a"), new LogEntry(1, "b")), 2));
            node.handleAppendEntries(appendRequest(1, 2, 1, List.of(), 1));

            assertEquals(2, node.getCommitIndex());
        }

        @Test
        void rejectedRequestFromValidLeaderStillResetsElectionTimer() {
            RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), new FakeTransport(), () -> 5);

            tick(node, 4);
            assertFalse(node.handleAppendEntries(appendRequest(1, 3, 1, List.of(), 0)).success());

            tick(node, 4);
            assertEquals(Role.FOLLOWER, node.getCurrentRole());
            tick(node, 1);
            assertEquals(Role.CANDIDATE, node.getCurrentRole());
        }

        private RaftNode voterWithLog(int... terms) {
    RaftNode node = new RaftNode("abc");
    for (int term : terms) {
        node.appendEntry(new LogEntry(term, "cmd"));
    }
    return node;
}

    private boolean voteFor(RaftNode voter, int lastLogIndex, int lastLogTerm) {
        return voter.handleRequestVote(
                new RequestVoteRequest(1, "def", lastLogIndex, lastLogTerm)).voteGranted();
    }

    @Test
    void higherLastLogTermWinsEvenWithShorterLog() {
        RaftNode voter = voterWithLog(1, 1, 1);
        assertTrue(voteFor(voter, 1, 2));
    }

    @Test
    void lowerLastLogTermLosesEvenWithLongerLog() {
        RaftNode voter = voterWithLog(2, 2, 2);
        assertFalse(voteFor(voter, 5, 1));
    }

    @Test
    void equalLastLogTermWithSameIndexIsGranted() {
        RaftNode voter = voterWithLog(2, 2, 2);
        assertTrue(voteFor(voter, 3, 2));
    }

    @Test
    void equalLastLogTermWithLongerIndexIsGranted() {
        RaftNode voter = voterWithLog(2, 2, 2);
        assertTrue(voteFor(voter, 4, 2));
    }

    @Test
    void equalLastLogTermWithShorterIndexIsRefused() {
        RaftNode voter = voterWithLog(2, 2, 2);
        assertFalse(voteFor(voter, 2, 2));
    }

    @Test
    void emptyVoterGrantsToEmptyCandidate() {
        RaftNode voter = voterWithLog();
        assertTrue(voteFor(voter, 0, 0));
    }

    @Test
    void emptyCandidateIsRefusedByVoterWithEntries() {
        RaftNode voter = voterWithLog(1, 1);
        assertFalse(voteFor(voter, 0, 0));
    }

    @Test
    void startElectionSendsRealLogInfo() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);
        node.appendEntry(new LogEntry(1, "a"));
        node.appendEntry(new LogEntry(1, "b"));

        for (int i = 0; i < 5; i++) {
            node.tick();
        }

        assertEquals(2, transport.sentRequests.size());
        for (FakeTransport.SentRequest sent : transport.sentRequests) {
            assertEquals(1, sent.request().term());
            assertEquals(2, sent.request().lastLogIndex());
            assertEquals(1, sent.request().lastLogTerm());
        }
    }

    @Test
    void newLeaderWithEmptyLogStartsNextIndexAtOne() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        node.becomeLeader();
        
        assertEquals(1, node.getNextIndex("def"));
        assertEquals(1, node.getNextIndex("ghi"));
        
        assertEquals(0, node.getMatchIndex("def"));
        assertEquals(0, node.getMatchIndex("ghi"));
    }

    @Test
    void newLeaderWithEntriesStartsNextIndexAfterLastEntry() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.appendEntry(new LogEntry(1, "a"));
        node.appendEntry(new LogEntry(1, "b"));
        node.appendEntry(new LogEntry(1, "c"));
        node.becomeCandidate();
        node.becomeLeader();

        assertEquals(4, node.getNextIndex("def"));
        assertEquals(4, node.getNextIndex("ghi"));

        assertEquals(0, node.getMatchIndex("def"));
        assertEquals(0, node.getMatchIndex("ghi"));
        
    }

    @Test
    void reElectionResetsLeaderState() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        node.becomeLeader();
        
        node.becomeFollower(5);
        node.appendEntry(new LogEntry(5, "a"));
        node.appendEntry(new LogEntry(5, "b"));
        node.becomeCandidate();
        node.becomeLeader();

        
        assertEquals(3, node.getNextIndex("def"));
        assertEquals(3, node.getNextIndex("ghi"));
        
        assertEquals(0, node.getMatchIndex("def"));
        assertEquals(0, node.getMatchIndex("ghi"));
    }

    @Test
    void followerProposalReturnsNegativeOne() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        assertEquals(-1, node.propose("cmd"));
        assertEquals(0, node.lastLogIndex());
    }

    @Test 
    void candidateProposalReturnsNegativeOne() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        assertEquals(-1, node.propose("cmd"));
        assertEquals(0, node.lastLogIndex());
    }

    @Test
    void leaderProposalAppendsEntry() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        node.becomeLeader();
        int index = node.propose("cmd");
        assertEquals(1, index);
        assertEquals(node.getCurrentTerm(), node.termAt(1));
    }

    @Test
    void secondProposalReturnsTwo() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.becomeCandidate();
        node.becomeLeader();
        node.propose("cmd1");
        assertEquals(node.getCurrentTerm(), node.termAt(1));
        int index2 = node.propose("cmd2");
        assertEquals(2, index2);
        assertEquals(node.getCurrentTerm(), node.termAt(2));
    }

    @Test
    void submittedCommandCompletesOnlyAfterCommit() throws Exception {
        RaftNode node = leaderWithKeyValueStore(new KeyValueStore());

        CompletableFuture<String> result = node.submit("SET x 1");

        assertFalse(result.isDone());
        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 1), "def");

        assertTrue(result.isDone());
        assertEquals("OK", result.get());
    }

    @Test
    void steppingDownFailsPendingSubmitAndReplacementAtItsIndexDoesNotCompleteIt() {
        KeyValueStore store = new KeyValueStore();
        RaftNode leader = leaderWithKeyValueStore(store);
        CompletableFuture<String> result = leader.submit("SET x 1");
        int higherTerm = leader.getCurrentTerm() + 1;

        assertTrue(leader.becomeFollower(higherTerm));
        assertTrue(result.isCompletedExceptionally());

        AppendEntriesResponse response = leader.handleAppendEntries(
                appendRequest(higherTerm, 0, 0, List.of(new LogEntry(higherTerm, "SET y 2")), 1));

        assertTrue(response.success());
        assertTrue(result.isCompletedExceptionally());
        assertEquals("NOT_FOUND", store.apply("GET x"));
        assertEquals("2", store.apply("GET y"));
    }

    @Test
    void submittedGetReturnsStateMachineResultAfterCommit() throws Exception {
        RaftNode node = leaderWithKeyValueStore(new KeyValueStore());
        CompletableFuture<String> setResult = node.submit("SET x 1");
        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 1), "def");
        assertEquals("OK", setResult.get());

        CompletableFuture<String> getResult = node.submit("GET x");
        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 2), "def");

        assertEquals("1", getResult.get());
    }

    @Test
    void submitOnFollowerReturnsExceptionallyCompletedFuture() {
        RaftNode follower = new RaftNode("abc");

        CompletableFuture<String> result = follower.submit("SET x 1");

        assertTrue(result.isCompletedExceptionally());
    }

    @Test
    void followerSubmitFailureIncludesKnownLeaderHint() throws Exception {
        RaftNode follower = new RaftNode("abc");
        follower.handleAppendEntries(appendRequest(1, 0, 0, List.of(), 0));

        NotLeaderException failure = notLeaderFailure(follower.submit("SET x 1"));

        assertEquals("leader", failure.getLeaderHint());
    }

    @Test
    void freshNodeSubmitFailureHasNullLeaderHint() throws Exception {
        RaftNode follower = new RaftNode("abc");

        NotLeaderException failure = notLeaderFailure(follower.submit("SET x 1"));

        assertNull(failure.getLeaderHint());
    }

    @Test
    void steppingDownWithAppendEntriesIncludesNewLeaderInPendingFailure() throws Exception {
        RaftNode leader = leaderWithKeyValueStore(new KeyValueStore());
        CompletableFuture<String> pending = leader.submit("SET x 1");
        int higherTerm = leader.getCurrentTerm() + 1;

        AppendEntriesResponse response = leader.handleAppendEntries(
                new AppendEntriesRequest(higherTerm, "new-leader", 0, 0, List.of(), 0));

        assertTrue(response.success());
        assertEquals("new-leader", leader.getCurrentLeaderId());
        assertEquals("new-leader", notLeaderFailure(pending).getLeaderHint());
    }

    @Test
    void submittedCommandCompletesInClusterAfterReplication() throws Exception {
        InMemoryNetwork network = new InMemoryNetwork();
        KeyValueStore store1 = new KeyValueStore();
        KeyValueStore store2 = new KeyValueStore();
        KeyValueStore store3 = new KeyValueStore();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"),
                () -> 100, new InMemoryStorage(), store1);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"),
                () -> 150, new InMemoryStorage(), store2);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"),
                () -> 200, new InMemoryStorage(), store3);
        network.register(node1);
        network.register(node2);
        network.register(node3);

        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) {
            network.step();
        }

        assertEquals(1, network.leaders().size());
        CompletableFuture<String> result = network.leaders().get(0).submit("SET x 1");
        for (int i = 0; i < 300 && !result.isDone(); i++) {
            network.step();
        }

        assertTrue(result.isDone());
        assertEquals("OK", result.get());
    }

    @Test
    void disconnectedLeaderSubmitFailsWhenReplacedByNewLeader() throws Exception {
        InMemoryNetwork network = new InMemoryNetwork();
        InMemoryStorage storage1 = new InMemoryStorage();
        InMemoryStorage storage2 = new InMemoryStorage();
        InMemoryStorage storage3 = new InMemoryStorage();
        KeyValueStore store1 = new KeyValueStore();
        KeyValueStore store2 = new KeyValueStore();
        KeyValueStore store3 = new KeyValueStore();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"),
                () -> 100, storage1, store1);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"),
                () -> 150, storage2, store2);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"),
                () -> 200, storage3, store3);
        network.register(node1);
        network.register(node2);
        network.register(node3);

        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) {
            network.step();
        }
        assertSame(node1, network.leaders().get(0));
        network.disconnect("abc");

        CompletableFuture<String> staleResult = node1.submit("SET x 1");
        assertFalse(staleResult.isDone());
        for (int i = 0; i < 300
                && node2.getCurrentRole() != Role.LEADER
                && node3.getCurrentRole() != Role.LEADER; i++) {
            network.step();
        }

        RaftNode newLeader = node2.getCurrentRole() == Role.LEADER ? node2 : node3;
        assertEquals(Role.LEADER, newLeader.getCurrentRole());
        CompletableFuture<String> committedResult = newLeader.submit("SET y 2");
        for (int i = 0; i < 300 && !committedResult.isDone(); i++) {
            network.step();
        }
        assertEquals("OK", committedResult.get());

        network.reconnect("abc");
        for (int i = 0; i < 300 && node1.getCurrentRole() == Role.LEADER; i++) {
            network.step();
        }
        assertEquals(Role.FOLLOWER, node1.getCurrentRole());
        for (int i = 0; i < 100 && !store1.apply("GET y").equals("2"); i++) {
            network.step();
        }

        assertTrue(staleResult.isCompletedExceptionally());
        assertEquals("NOT_FOUND", store1.apply("GET x"));
        assertEquals("2", store1.apply("GET y"));
    }

    private static RaftNode leaderWithKeyValueStore(KeyValueStore store) {
        RaftNode node = new RaftNode(
                "abc", Set.of("def", "ghi"), new FakeTransport(), () -> 5,
                new InMemoryStorage(), store);
        node.becomeCandidate();
        node.becomeLeader();
        return node;
    }

    private static NotLeaderException notLeaderFailure(CompletableFuture<String> future) throws Exception {
        ExecutionException failure = assertThrows(ExecutionException.class, future::get);
        assertTrue(failure.getCause() instanceof NotLeaderException);
        return (NotLeaderException) failure.getCause();
    }

    @Test
    void emptyLogLeaderSendsAPlainHeartbeat() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);
        node.becomeCandidate();
        node.becomeLeader();

        assertEquals(2, transport.sentAppendEntries.size());
        for (FakeTransport.SentAppendEntries sent : transport.sentAppendEntries) {
            assertEquals(new AppendEntriesRequest(1, "abc", 0, 0, List.of(), 0), sent.request());
        }   
    }

    @Test
    void proposedEntryReplicatesImmediatelyAndResetsHeartbeatTimer() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);
        node.becomeCandidate();
        node.becomeLeader();

        tick(node, RaftNode.HEARTBEAT_INTERVAL / 2);
        node.propose("cmd");

        assertEquals(4, transport.sentAppendEntries.size());
        for (FakeTransport.SentAppendEntries sent : transport.sentAppendEntries.subList(2, 4)) {
            assertEquals(new AppendEntriesRequest(
                    1, "abc", 0, 0, List.of(new LogEntry(1, "cmd")), 0), sent.request());
        }

        tick(node, RaftNode.HEARTBEAT_INTERVAL - 1);
        assertEquals(4, transport.sentAppendEntries.size());
        tick(node, 1);
        assertEquals(6, transport.sentAppendEntries.size());
    }

    @Test
    void leaderWithExistingLogSendsEmptyHeartbeat() {
        FakeTransport transport = new FakeTransport();
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"), transport, () -> 5);
        node.appendEntry(new LogEntry(1, "a"));
        node.appendEntry(new LogEntry(1, "b"));
        node.becomeCandidate();
        node.becomeLeader();

        assertEquals(2, transport.sentAppendEntries.size());
        for (FakeTransport.SentAppendEntries sent : transport.sentAppendEntries) {
            assertEquals(new AppendEntriesRequest(1, "abc", 2, 1, List.of(), 0), sent.request());
        }
    }

    @Test
    void successfulAppendReturnsMatchIndex() {
        RaftNode node = new RaftNode("abc");
        node.appendEntry(new LogEntry(1, "a"));

        AppendEntriesResponse response = node.handleAppendEntries(
                appendRequest(1, 1, 1, List.of(new LogEntry(1, "b"), new LogEntry(1, "c")), 0));

        assertTrue(response.success());
        assertEquals(3, response.matchIndex());
    }

    @Test
    void leaderDoesNotCommitEntriesUntilReplicated() {
        RaftNode node = leaderWithThreeEntries();

        assertEquals(0, node.getCommitIndex());
    }

    @Test
    void majoritySuccessAtLastLogIndexCommitsEntries() {
        RaftNode node = leaderWithThreeEntries();

        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 3), "def");

        assertEquals(3, node.getCommitIndex());
        assertEquals(List.of("a", "b", "c"), node.applied);
    }

    @Test
    void laterCommitAdvanceAppliesOnlyNewEntries() {
        RaftNode node = leaderWithThreeEntries();
        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 3), "def");

        assertEquals(4, node.propose("d"));
        AppendEntriesResponse success = new AppendEntriesResponse(node.getCurrentTerm(), true, 4);
        node.handleAppendEntriesResponse(success, "def");

        assertEquals(List.of("a", "b", "c", "d"), node.applied);

        node.handleAppendEntriesResponse(success, "def");
        assertEquals(List.of("a", "b", "c", "d"), node.applied);
    }

    @Test
    void committedEntriesApplyToStateMachineInOrderExactlyOnce() {
        List<String> seen = new ArrayList<>();
        RaftNode node = new RaftNode(
                "abc", Set.of(), new FakeTransport(), () -> 5, new InMemoryStorage(),
                command -> {
                    seen.add(command);
                    return "";
                });
        List<LogEntry> entries = List.of(
                new LogEntry(1, "first"),
                new LogEntry(1, "second"),
                new LogEntry(1, "third"));

        AppendEntriesResponse response = node.handleAppendEntries(
                appendRequest(1, 0, 0, entries, 3));

        assertTrue(response.success());
        assertEquals(List.of("first", "second", "third"), seen);
    }

    @Test
    void uncommittedEntriesAreNotAppliedToStateMachine() {
        List<String> seen = new ArrayList<>();
        RaftNode node = new RaftNode(
                "abc", Set.of(), new FakeTransport(), () -> 5, new InMemoryStorage(),
                command -> {
                    seen.add(command);
                    return "";
                });

        AppendEntriesResponse response = node.handleAppendEntries(
                appendRequest(1, 0, 0, List.of(
                        new LogEntry(1, "first"),
                        new LogEntry(1, "second"),
                        new LogEntry(1, "third")), 0));

        assertTrue(response.success());
        assertEquals(List.of(), seen);
    }

    @Test
    void majoritySuccessCommitsOnlyThroughTheReportedMatchIndex() {
        RaftNode node = leaderWithThreeEntries();

        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 2), "def");

        assertEquals(2, node.getCommitIndex());
    }

    @Test
    void secondPeerSuccessDoesNotMoveCommitIndexPastLastEntry() {
        RaftNode node = leaderWithThreeEntries();
        AppendEntriesResponse success = new AppendEntriesResponse(node.getCurrentTerm(), true, 3);

        node.handleAppendEntriesResponse(success, "def");
        node.handleAppendEntriesResponse(success, "ghi");

        assertEquals(3, node.getCommitIndex());
    }

    @Test
    void onlyCurrentTermEntryAdvancesCommitIndexForOlderEntries() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        assertTrue(node.becomeCandidate());
        assertTrue(node.becomeCandidate());
        node.appendEntry(new LogEntry(1, "a"));
        node.appendEntry(new LogEntry(1, "b"));
        node.appendEntry(new LogEntry(1, "c"));
        assertTrue(node.becomeLeader());

        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 3), "def");
        assertEquals(0, node.getCommitIndex());

        assertEquals(4, node.propose("new"));
        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 4), "def");

        assertEquals(4, node.getCommitIndex());
    }

    @Test
    void successfulAppendResponseUpdatesOnlyRespondingPeer() {
        RaftNode node = leaderWithThreeEntries();

        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 3), "def");

        assertEquals(3, node.getMatchIndex("def"));
        assertEquals(4, node.getNextIndex("def"));
        assertEquals(0, node.getMatchIndex("ghi"));
        assertEquals(4, node.getNextIndex("ghi"));
    }

    @Test
    void failedAppendResponsesDecrementNextIndex() {
        RaftNode node = leaderWithThreeEntries();

        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), false, 2), "def");
        assertEquals(3, node.getNextIndex("def"));

        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), false, 1), "def");
        assertEquals(2, node.getNextIndex("def"));
        assertEquals(4, node.getNextIndex("ghi"));
    }

    @Test
    void failedAppendResponsesNeverDecrementNextIndexBelowOne() {
        RaftNode node = leaderWithThreeEntries();
        AppendEntriesResponse failure = new AppendEntriesResponse(node.getCurrentTerm(), false, 0);

        for (int i = 0; i < 10; i++) {
            node.handleAppendEntriesResponse(failure, "def");
        }

        assertEquals(1, node.getNextIndex("def"));
        assertEquals(0, node.getMatchIndex("def"));
        assertEquals(4, node.getNextIndex("ghi"));
    }

    @Test
    void staleSuccessfulAppendResponseDoesNotLowerMatchIndex() {
        RaftNode node = leaderWithThreeEntries();

        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 3), "def");
        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 1), "def");

        assertEquals(3, node.getMatchIndex("def"));
        assertEquals(4, node.getNextIndex("def"));
        assertEquals(0, node.getMatchIndex("ghi"));
        assertEquals(4, node.getNextIndex("ghi"));
    }

    @Test
    void lowerTermAppendEntriesResponseDoesNotChangeReplicationIndexes() {
        RaftNode node = leaderWithThreeEntries();

        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm() - 1, true, 3), "def");

        assertEquals(0, node.getMatchIndex("def"));
        assertEquals(4, node.getNextIndex("def"));
        assertEquals(0, node.getMatchIndex("ghi"));
        assertEquals(4, node.getNextIndex("ghi"));
    }

    @Test
    void appendEntriesResponseAfterSteppingDownDoesNotChangeReplicationIndexes() {
        RaftNode node = leaderWithThreeEntries();
        node.becomeFollower(node.getCurrentTerm() + 1);

        node.handleAppendEntriesResponse(
                new AppendEntriesResponse(node.getCurrentTerm(), true, 3), "def");

        assertEquals(0, node.getMatchIndex("def"));
        assertEquals(4, node.getNextIndex("def"));
        assertEquals(0, node.getMatchIndex("ghi"));
        assertEquals(4, node.getNextIndex("ghi"));
    }

    private static RaftNode leaderWithThreeEntries() {
        RaftNode node = new RaftNode("abc", Set.of("def", "ghi"));
        node.appendEntry(new LogEntry(1, "a"));
        node.appendEntry(new LogEntry(1, "b"));
        node.appendEntry(new LogEntry(1, "c"));
        node.becomeCandidate();
        node.becomeLeader();
        return node;
    }

    @Test
    void proposalIsReplicatedCommittedAndAppliedOnAllNodes() {
        InMemoryNetwork network = new InMemoryNetwork();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"), () -> 100);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"), () -> 150);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"), () -> 200);

        network.register(node1);
        network.register(node2);
        network.register(node3);

        for (int i = 0; i < 100 && network.leaders().isEmpty(); i++) {
            network.step();
        }

        assertEquals(1, network.leaders().size());
        RaftNode leader = network.leaders().get(0);
        assertEquals(Role.LEADER, leader.getCurrentRole());
        leader.propose("x");

        for(int i = 0; i < 120 && network.leaders().size() == 1; i++) {
            network.step();
        }
        assertEquals(List.of("x"), node1.applied);
        assertEquals(List.of("x"), node2.applied);
        assertEquals(List.of("x"), node3.applied);
    }

    @Test
    void disconnectedFollowerCatchesUpAfterReconnecting() {
        InMemoryNetwork network = new InMemoryNetwork();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"), () -> 100);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"), () -> 150);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"), () -> 200);
        network.register(node1);
        network.register(node2);
        network.register(node3);

        
        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) {
            network.step();
        }
        assertEquals(1, network.leaders().size());  
        RaftNode leader = network.leaders().get(0);
        assertSame(node1, leader);
        network.disconnect("ghi");

        leader.propose("x");
        leader.propose("y");
    
        for(int i = 0; i < 200; i++) network.step();
        assertEquals(List.of("x", "y"), node1.applied);
        assertEquals(List.of("x", "y"), node2.applied);
        assertEquals(List.of(), node3.applied);
        
        network.reconnect("ghi");
    
        for (int i = 0; i < 600 && !node3.applied.equals(List.of("x", "y")); i++) {
            network.step();
        }
        assertEquals(List.of("x", "y"), node1.applied);
        assertEquals(List.of("x", "y"), node2.applied);
        assertEquals(List.of("x", "y"), node3.applied);
    }

    @Test
    void uncommittedEntriesFromOldLeaderAreOverwritten() {
        InMemoryNetwork network = new InMemoryNetwork();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"), () -> 100);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"), () -> 150);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"), () -> 200);
        network.register(node1);
        network.register(node2);
        network.register(node3);
        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) network.step();
        assertSame(node1, network.leaders().get(0));
        network.disconnect("abc");
        assertEquals(1, node1.propose("stale"));

        for (int i = 0; i < 600 && !(node2.getCurrentRole() == Role.LEADER || node3.getCurrentRole() == Role.LEADER); i++) {
            network.step();
        }
        RaftNode newLeader = (node2.getCurrentRole() == Role.LEADER) ? node2 : node3;
        RaftNode otherFollower = (newLeader == node2) ? node3 : node2;
        assertTrue(newLeader.getCurrentTerm() > node1.getCurrentTerm());
        assertEquals(1, newLeader.propose("fresh"));
        for (int i = 0; i < 300 && !otherFollower.applied.equals(List.of("fresh")); i++) {
            network.step();
        }
        assertEquals(List.of("fresh"), otherFollower.applied);
        assertEquals(List.of(), node1.applied);   
        network.reconnect("abc");
        for (int i = 0; i < 600 && !node1.applied.equals(List.of("fresh")); i++) {
            network.step();
        }
        assertEquals(List.of("fresh"), newLeader.applied);
        assertEquals(Role.FOLLOWER, node1.getCurrentRole());
        assertEquals(1, node1.lastLogIndex());
        assertEquals(newLeader.getCurrentTerm(), node1.termAt(1));
    }

    @Test
    void restartedFollowerKeepsItsLogAndRejoins() {
        InMemoryNetwork network = new InMemoryNetwork();
        InMemoryStorage storage1 = new InMemoryStorage();
        InMemoryStorage storage2 = new InMemoryStorage();
        InMemoryStorage storage3 = new InMemoryStorage();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"), () -> 100, storage1);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"), () -> 150, storage2);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"), () -> 200, storage3);
        network.register(node1);
        network.register(node2);
        network.register(node3);

        
        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) network.step();
        assertEquals(1, network.leaders().size());
        RaftNode leader = network.leaders().get(0);
        assertEquals(1, leader.propose("x"));
        for (int i = 0; i < 300 && !(node1.applied.equals(List.of("x")) && node2.applied.equals(List.of("x")) && node3.applied.equals(List.of("x"))); i++) network.step();
        assertEquals(List.of("x"), node1.applied);
        assertEquals(List.of("x"), node2.applied);
        assertEquals(List.of("x"), node3.applied);
        
        network.crash("def");
        
        RaftNode restarted = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"), () -> 150, storage2);
        network.register(restarted);
        assertEquals(leader.getCurrentTerm(), restarted.getCurrentTerm());

        assertEquals(1, restarted.lastLogIndex()); 
        assertEquals(Role.FOLLOWER, restarted.getCurrentRole());
        assertEquals(List.of(), restarted.applied);      
        for (int i = 0; i < 300; i++) network.step();
        
        assertEquals(1, network.leaders().size());
        assertSame(leader, network.leaders().get(0));  
        assertEquals(1, leader.getCurrentTerm());
        assertEquals(1, network.leaders().size());
        assertEquals(List.of("x"), restarted.applied);
    }

    @Test
    void committedEntrySurvivesLeaderCrash() {
        
        InMemoryNetwork network = new InMemoryNetwork();
        InMemoryStorage storage1 = new InMemoryStorage();
        InMemoryStorage storage2 = new InMemoryStorage();
        InMemoryStorage storage3 = new InMemoryStorage();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"), () -> 100, storage1);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"), () -> 150, storage2);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"), () -> 200, storage3);
        network.register(node1);
        network.register(node2);
        network.register(node3);

        
        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) network.step();
        assertSame(node1, network.leaders().get(0));
        assertEquals(1, node1.propose("x"));
        for (int i = 0; i < 300 && !(node1.applied.equals(List.of("x")) && node2.applied.equals(List.of("x")) && node3.applied.equals(List.of("x"))); i++) network.step();
        assertEquals(List.of("x"), node1.applied);
        assertEquals(List.of("x"), node2.applied);
        assertEquals(List.of("x"), node3.applied);
        
        network.crash("abc");

        for (int i = 0; i < 600 && network.leaders().isEmpty(); i++) network.step();
        assertEquals(1, network.leaders().size());
        RaftNode newLeader = network.leaders().get(0);
        assertNotSame(node1, newLeader);
        
        assertTrue(newLeader.getCurrentTerm() > 1);
        assertEquals(List.of("x"), newLeader.applied);   // commited entry survived

        RaftNode restarted = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"), () -> 100, storage1);
        network.register(restarted);
        assertEquals(1, restarted.getCurrentTerm());
        assertEquals(1, restarted.lastLogIndex());
        for (int i = 0; i < 300; i++) network.step();
        assertEquals(1, network.leaders().size());
        assertSame(newLeader, network.leaders().get(0));
        assertEquals(Role.FOLLOWER, restarted.getCurrentRole());
        assertEquals(newLeader.getCurrentTerm(), restarted.getCurrentTerm());
        assertEquals(List.of("x"), restarted.applied);
    }

    @Test
    void proposedCommandAppliesToEachNodesKeyValueStore() {
        InMemoryNetwork network = new InMemoryNetwork();
        KeyValueStore store1 = new KeyValueStore();
        KeyValueStore store2 = new KeyValueStore();
        KeyValueStore store3 = new KeyValueStore();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"),
                () -> 100, new InMemoryStorage(), store1);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"),
                () -> 150, new InMemoryStorage(), store2);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"),
                () -> 200, new InMemoryStorage(), store3);
        network.register(node1);
        network.register(node2);
        network.register(node3);

        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) {
            network.step();
        }

        assertEquals(1, network.leaders().size());
        RaftNode leader = network.leaders().get(0);
        assertEquals(1, leader.propose("SET x 1"));
        for (int i = 0; i < 300
                && !(store1.apply("GET x").equals("1")
                && store2.apply("GET x").equals("1")
                && store3.apply("GET x").equals("1")); i++) {
            network.step();
        }

        assertEquals("1", store1.apply("GET x"));
        assertEquals("1", store2.apply("GET x"));
        assertEquals("1", store3.apply("GET x"));
    }

    @Test
    void restartedFollowerRebuildsKeyValueStoreFromCommittedLog() {
        InMemoryNetwork network = new InMemoryNetwork();
        InMemoryStorage storage1 = new InMemoryStorage();
        InMemoryStorage storage2 = new InMemoryStorage();
        InMemoryStorage storage3 = new InMemoryStorage();
        KeyValueStore store1 = new KeyValueStore();
        KeyValueStore store2 = new KeyValueStore();
        KeyValueStore store3 = new KeyValueStore();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"),
                () -> 100, storage1, store1);
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"),
                () -> 150, storage2, store2);
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"),
                () -> 200, storage3, store3);
        network.register(node1);
        network.register(node2);
        network.register(node3);

        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) {
            network.step();
        }

        assertEquals(1, network.leaders().size());
        RaftNode leader = network.leaders().get(0);
        assertEquals(1, leader.propose("SET x 1"));
        for (int i = 0; i < 300
                && !(store1.apply("GET x").equals("1")
                && store2.apply("GET x").equals("1")
                && store3.apply("GET x").equals("1")); i++) {
            network.step();
        }
        assertEquals("1", store1.apply("GET x"));
        assertEquals("1", store2.apply("GET x"));
        assertEquals("1", store3.apply("GET x"));

        network.crash("ghi");
        KeyValueStore restartedStore = new KeyValueStore();
        RaftNode restarted = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"),
                () -> 200, storage3, restartedStore);
        network.register(restarted);
        assertEquals("NOT_FOUND", restartedStore.apply("GET x"));

        for (int i = 0; i < 100 && !restartedStore.apply("GET x").equals("1"); i++) {
            network.step();
        }

        assertEquals("1", restartedStore.apply("GET x"));
    }

    @Test
    void replayedCommandIsNotAppliedTwice() throws Exception {
        InMemoryNetwork network = new InMemoryNetwork();
        KeyValueStore store1 = new KeyValueStore();
        KeyValueStore store2 = new KeyValueStore();
        KeyValueStore store3 = new KeyValueStore();
        RaftNode node1 = new RaftNode("abc", Set.of("def", "ghi"), network.transportFor("abc"),
                () -> 100, new InMemoryStorage(), new DeduplicatingStateMachine(store1));
        RaftNode node2 = new RaftNode("def", Set.of("abc", "ghi"), network.transportFor("def"),
                () -> 150, new InMemoryStorage(), new DeduplicatingStateMachine(store2));
        RaftNode node3 = new RaftNode("ghi", Set.of("abc", "def"), network.transportFor("ghi"),
                () -> 200, new InMemoryStorage(), new DeduplicatingStateMachine(store3));
        network.register(node1);
        network.register(node2);
        network.register(node3);

        for (int i = 0; i < 300 && network.leaders().isEmpty(); i++) network.step();
        RaftNode leader = network.leaders().get(0);

        String first = DeduplicatingStateMachine.format("c1", 1, "SET x 1");
        String second = DeduplicatingStateMachine.format("c2", 1, "SET x 2");

       
        assertEquals("OK", await(network, leader.submit(first)));
        assertEquals("OK", await(network, leader.submit(second)));
        

        assertEquals("OK", await(network, leader.submit(first)));
        assertEquals("2", store1.apply("GET x"));
    
        for (int i = 0; i < 150; i++) network.step();
        
        assertEquals("2", store1.apply("GET x"));
        assertEquals("2", store2.apply("GET x"));
        assertEquals("2", store3.apply("GET x"));
}

    private static String await(InMemoryNetwork network, CompletableFuture<String> future) throws Exception {
        for (int i = 0; i < 300 && !future.isDone(); i++) network.step();
            assertTrue(future.isDone());
            return future.get();
    }
}

