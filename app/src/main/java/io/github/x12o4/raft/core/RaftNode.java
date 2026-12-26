package io.github.x12o4.raft.core;

import io.github.x12o4.raft.rpc.RequestVoteRequest;
import io.github.x12o4.raft.rpc.RequestVoteResponse;
import io.github.x12o4.raft.rpc.AppendEntriesRequest;
import io.github.x12o4.raft.rpc.AppendEntriesResponse;
import io.github.x12o4.raft.storage.InMemoryStorage;
import io.github.x12o4.raft.storage.PersistentState;
import io.github.x12o4.raft.storage.Storage;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.ArrayList;
import java.util.Map;
import java.util.HashMap;
import io.github.x12o4.raft.transport.NoOpTransport;
import io.github.x12o4.raft.transport.Transport;
import java.util.function.IntSupplier;


public class RaftNode {
    private final String nodeId;
    private final Set<String> votesReceived = new HashSet<>();
    private final Set<String> peerIds;
    private int currentTerm;
    private final IntSupplier electionTimeout;
    private String votedFor; // corresponds to the nodeId of a candidate that received this node's vote in
    private Role currentRole;
    private final Transport transport;
    private int target;
    private int elapsedCount;
    public static final int MIN_ELECTION_TIMEOUT = 150; 
    public static final int MAX_ELECTION_TIMEOUT = 300; 
    static final int HEARTBEAT_INTERVAL = 20;
    private int ticksSinceLastHeartbeat;
    private List<LogEntry> log = new ArrayList<>();
    private int commitIndex = 0;
    private int lastApplied = 0;
    List<String> applied = new ArrayList<>();
    private final Map<String, Integer> nextIndex = new HashMap<>();
    private final Map<String, Integer> matchIndex = new HashMap<>();
    private final Storage storage;
    private final StateMachine stateMachine;
    private final Map<Integer, CompletableFuture<String>> pending = new HashMap<>();
    private String currentLeaderId;
    

    public RaftNode(String nodeId, Set<String> peerIds, Transport transport, IntSupplier electionTimeout, Storage storage) {
        this(nodeId, peerIds, transport, electionTimeout, storage, command -> "");
    }

    public RaftNode(String nodeId, Set<String> peerIds, Transport transport, IntSupplier electionTimeout, Storage storage, StateMachine stateMachine) {
        this.nodeId = nodeId;
        this.peerIds = new HashSet<>(peerIds);
        this.transport = transport;
        this.storage = storage;
        this.electionTimeout = electionTimeout;   // must come BEFORE the timer call below
        PersistentState savedState = storage.load();
        this.currentTerm = savedState.currentTerm();
        this.votedFor = savedState.votedFor();
        this.log = new ArrayList<>(savedState.log());
        this.currentRole = Role.FOLLOWER;
        this.stateMachine = stateMachine;
        newTargetandResetCounter();
    }
    
    public RaftNode(String nodeId, Set<String> peerIds, Transport transport, IntSupplier electionTimeout) {
        this(nodeId, peerIds, transport, electionTimeout, new InMemoryStorage());
    }
    public RaftNode(String nodeId, Set<String> peerIds, Transport transport) {
        this(nodeId, peerIds, transport,
                () -> ThreadLocalRandom.current().nextInt(MIN_ELECTION_TIMEOUT, MAX_ELECTION_TIMEOUT));
    }

    public RaftNode(String nodeId, Set<String> peerIds) {
        this(nodeId, peerIds, new NoOpTransport());
    }

    public RaftNode(String nodeId) {
        this(nodeId, Set.of());
    }

    public int majoritySize() {
        return (peerIds.size() + 1) / 2 + 1; // +1 to include self in the count
    }

    public boolean becomeCandidate() {
        if (currentRole == Role.FOLLOWER || currentRole == Role.CANDIDATE) {
            currentLeaderId = null;
            currentTerm++;
            votesReceived.clear();
            votesReceived.add(nodeId);
            votedFor = nodeId;
            currentRole = Role.CANDIDATE;
            persist();
            return true;
        }
        return false;
    }

    public boolean becomeLeader() {
        if (currentRole == Role.CANDIDATE) {
            currentRole = Role.LEADER;
            System.out.println("Node " + nodeId + " became leader in term " + currentTerm);
            ticksSinceLastHeartbeat = 0;
            for (String peerId : peerIds) {
                nextIndex.put(peerId, lastLogIndex() + 1);
                matchIndex.put(peerId, 0);
            }
            sendHeartbeats();
            return true;
        }
        return false;
    }

    public boolean becomeFollower(int term) {
        return becomeFollower(term, null);
    }

    public boolean becomeFollower(int term, String leaderId) {
        if (term < currentTerm) {
            return false;
        }
        boolean wasLeader = currentRole == Role.LEADER;
        boolean termChanged = term > currentTerm;
        if (termChanged) {
            currentLeaderId = null;
            currentTerm = term;
            votedFor = null;
        }
        if (leaderId != null) {
            currentLeaderId = leaderId;
        }
        currentRole = Role.FOLLOWER;
        if (termChanged) {
            persist();
        }
        if (wasLeader) {
            failPending();
        }
        return true;
    }

    public String getNodeId() {
        return nodeId;
    }

    public int getCurrentTerm() {
        return currentTerm;
    }

    public String getVotedFor() {
        return votedFor;
    }

    public Role getCurrentRole() {
        return currentRole;
    }

    public String getCurrentLeaderId() {
        return currentLeaderId;
    }

    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        if (request.term() > currentTerm) {
            becomeFollower(request.term());
        } else if (request.term() < currentTerm) {
            return new RequestVoteResponse(currentTerm, false);
        }

        boolean canVote = votedFor == null || votedFor.equals(request.candidateId());
        if (canVote && isCandidateLogUpToDate(request)) {
            votedFor = request.candidateId();
            newTargetandResetCounter();
            persist();
            return new RequestVoteResponse(currentTerm, true);
        }
        return new RequestVoteResponse(currentTerm, false);
    }

    public void handleRequestVoteResponse(RequestVoteResponse response, String voterId) {
        if(response.term() > currentTerm) {
            becomeFollower(response.term());
            return;
        }
        if(currentRole != Role.CANDIDATE) {
            return;
        }
        if(response.term() < currentTerm) {
            return; 
        }
        if(!response.voteGranted()) {
            return;
        }
        votesReceived.add(voterId);
        if(votesReceived.size() >= majoritySize()) {
            becomeLeader();
        }
        
    }
    private boolean isCandidateLogUpToDate(RequestVoteRequest request) {
        if(request.lastLogTerm() > lastLogTerm()) {
            return true;
        } else if (request.lastLogTerm() < lastLogTerm()) {
            return false;
        }   
        return request.lastLogIndex() >= lastLogIndex();
    }

    private void newTargetandResetCounter() {
        target = electionTimeout.getAsInt();
        elapsedCount = 0;
    }

    private void startElection() {
        if (!becomeCandidate()) {
            return;
        }
        newTargetandResetCounter();
        RequestVoteRequest request = new RequestVoteRequest(currentTerm, nodeId, lastLogIndex(), lastLogTerm());
        for (String peerId : peerIds) {
            transport.sendRequestVote(peerId, request);
        }
    }

    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        boolean logChanged = false;
        if(request.term() < currentTerm) {
            return new AppendEntriesResponse(currentTerm, false, 0);
        } 
        becomeFollower(request.term(), request.leaderId());
        newTargetandResetCounter();
        if (request.prevLogIndex() > lastLogIndex()) {
            return new AppendEntriesResponse(currentTerm, false, lastLogIndex());
        }
        if (termAt(request.prevLogIndex()) != request.prevLogTerm()) {
            return new AppendEntriesResponse(currentTerm, false, request.prevLogIndex() - 1);
        }
        int index = request.prevLogIndex();
        for (LogEntry entry : request.entries()) {
            index++;
            if (index <= lastLogIndex()) {
                if (termAt(index) != entry.term()) {
                    log.subList(index - 1, log.size()).clear();  // conflict, drop this entry and all after it
                    log.add(entry);
                    logChanged = true;
                }
            } else {
                log.add(entry); 
                logChanged = true;
            }
        }

        if(logChanged) {
            persist();
        }

        if(request.leaderCommit() > commitIndex) {
            int lastNewIndex = request.prevLogIndex() + request.entries().size();
            commitIndex = Math.min(request.leaderCommit(), lastNewIndex);
            applyCommited();
        }
        
        
        return new AppendEntriesResponse(currentTerm, true, request.prevLogIndex() + request.entries().size());
    }

    private void sendHeartbeats() {
    for (String peerId : peerIds) {
        int next = nextIndex.get(peerId);
        int prevLogIndex = next - 1;
        int prevLogTerm = termAt(prevLogIndex);
        List<LogEntry> entries = new ArrayList<>(log.subList(next - 1, log.size()));
        transport.sendAppendEntries(peerId, new AppendEntriesRequest(
                currentTerm, nodeId, prevLogIndex, prevLogTerm, entries, commitIndex));
    }
}

    public void tick() {
        if (currentRole == Role.LEADER) {
            ticksSinceLastHeartbeat++;
            if (ticksSinceLastHeartbeat >= HEARTBEAT_INTERVAL) {
                sendHeartbeats();
                ticksSinceLastHeartbeat = 0;
            }
            return;
        }
        elapsedCount++;
        if (elapsedCount >= target) {
            startElection();
        }
    }

    public void handleAppendEntriesResponse(AppendEntriesResponse response, String followerId) {
        if(response.term() > currentTerm) {
            becomeFollower(response.term());
        }
        if(currentRole != Role.LEADER) {
            return;
        }
        if(response.term() < currentTerm) {
            return;
        }
        if (!nextIndex.containsKey(followerId)) return;
        if(response.success()) {
            matchIndex.put(followerId,
                    Math.max(matchIndex.getOrDefault(followerId, 0), response.matchIndex()));
            nextIndex.put(followerId, matchIndex.get(followerId) + 1);
            advanceCommitIndex();
        }
       else {
             int currentNextIndex = nextIndex.get(followerId);
             int hintedNextIndex = response.matchIndex() + 1;
             nextIndex.put(followerId,
                     Math.max(1, Math.min(currentNextIndex - 1, hintedNextIndex)));
       }
    }

    int lastLogIndex() {
        return log.size();
    }

    int lastLogTerm() {
        return termAt(lastLogIndex());
    }

    int termAt(int index) {
        if(index == 0) return 0; 
        return log.get(index - 1).term();
    }

    void appendEntry(LogEntry entry) {
        log.add(entry);
        persist();
    }

    public int getCommitIndex() {
        return commitIndex;
    }

    List<LogEntry> logEntries() {
        return List.copyOf(log);
    }

    int getNextIndex(String peerId) { return nextIndex.get(peerId); }
    int getMatchIndex(String peerId) { return matchIndex.get(peerId); }

    public int propose(String command) {
        if (currentRole != Role.LEADER) {
            return -1; // Only the leader can propose entries
        }
        LogEntry entry = new LogEntry(currentTerm, command);
        log.add(entry);
        persist();
        ticksSinceLastHeartbeat = 0;
        sendHeartbeats();
        return lastLogIndex();
    }

    public CompletableFuture<String> submit(String command) {
        if (currentRole != Role.LEADER) {
            return CompletableFuture.failedFuture(new NotLeaderException(currentLeaderId));
        }
        int index = propose(command);
        CompletableFuture<String> future = new CompletableFuture<>();
        pending.put(index, future);
        return future;
    }
    private void advanceCommitIndex() {
        for (int N = lastLogIndex(); N > commitIndex; N--) {
            int count = 1; // Count self
            for (String peerId : peerIds) {
                if (matchIndex.getOrDefault(peerId, 0) >= N) {
                    count++;
                }
            }
            if (count >= majoritySize() && termAt(N) == currentTerm) {
                commitIndex = N;
                applyCommited();
                break;
            }
        }
    }

    public void applyCommited() {
        while(lastApplied < commitIndex) {
            lastApplied++;
            LogEntry entry = log.get(lastApplied - 1);
            applied.add(entry.command());
            String result = stateMachine.apply(entry.command());
            CompletableFuture<String> future = pending.remove(lastApplied);
            if (future != null) {
                future.complete(result);
            }
        }
    }

    private void persist() {
        storage.save(new PersistentState(currentTerm, votedFor, log));
    }

    private void failPending() {
    for (CompletableFuture<String> waiting : pending.values()) {
        waiting.completeExceptionally(new NotLeaderException(currentLeaderId));
    }
    pending.clear();
}
    
}
