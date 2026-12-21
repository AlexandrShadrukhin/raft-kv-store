package ru.shadrukhin.raft.core;

import ru.shadrukhin.raft.rpc.AppendEntries;
import ru.shadrukhin.raft.rpc.RaftTransport;
import ru.shadrukhin.raft.rpc.RequestVote;
import ru.shadrukhin.raft.storage.RaftStateStorage;
import ru.shadrukhin.raft.storage.RaftStateStorage.State;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

public final class RaftNode {
    private final RaftConfig config;
    private final RaftStateStorage storage;
    private final RaftTransport transport;
    private final LongSupplier nanoTime;
    private final LongSupplier electionTimeoutMs;
    private final Supplier<LogPosition> logTail;
    private final List<String> peers;

    private State state;
    private NodeRole role = NodeRole.FOLLOWER;
    private String leaderId;
    private final Set<String> votes = new HashSet<>();
    private long electionDeadline;
    private long heartbeatDeadline;

    public RaftNode(RaftConfig config, RaftStateStorage storage, RaftTransport transport) {
        this(config, storage, transport, System::nanoTime,
                () -> ThreadLocalRandom.current().nextLong(config.minElectionMs(), config.maxElectionMs() + 1L),
                () -> LogPosition.EMPTY);
    }

    public RaftNode(RaftConfig config, RaftStateStorage storage, RaftTransport transport,
                    LongSupplier nanoTime, LongSupplier electionTimeoutMs, Supplier<LogPosition> logTail) {
        this.config = config;
        this.storage = storage;
        this.transport = transport;
        this.nanoTime = nanoTime;
        this.electionTimeoutMs = electionTimeoutMs;
        this.logTail = logTail;
        peers = config.members().stream().filter(id -> !id.equals(config.nodeId())).sorted().toList();
        state = storage.load();
        resetElectionTimer();
    }

    public synchronized NodeStatus status() {
        return new NodeStatus(config.nodeId(), state.currentTerm(), state.votedFor(), role,
                leaderId, votes, electionDeadline, heartbeatDeadline);
    }

    public void tick() {
        Runnable send;
        synchronized (this) {
            long now = nanoTime.getAsLong();
            if (role == NodeRole.LEADER) {
                if (now - heartbeatDeadline < 0) {
                    return;
                }
                send = prepareHeartbeat();
            } else {
                if (now - electionDeadline < 0) {
                    return;
                }
                send = startElection();
            }
        }
        send.run();
    }

    private Runnable startElection() {
        persist(new State(Math.incrementExact(state.currentTerm()), config.nodeId()));
        role = NodeRole.CANDIDATE;
        leaderId = null;
        votes.clear();
        votes.add(config.nodeId());
        resetElectionTimer();
        if (votes.size() >= config.quorum()) {
            return becomeLeader();
        }

        var tail = logTail.get();
        var request = new RequestVote(state.currentTerm(), config.nodeId(), tail.index(), tail.term());
        return () -> peers.forEach(peer -> transport.requestVote(peer, request,
                reply -> onVoteResponse(peer, request.term(), reply)));
    }

    public synchronized RequestVote.Response onRequestVote(RequestVote request) {
        if (request.term() < state.currentTerm() || !peers.contains(request.candidateId())) {
            return new RequestVote.Response(state.currentTerm(), false);
        }
        boolean newer = request.term() > state.currentTerm();
        boolean eligible = newer || state.votedFor() == null || state.votedFor().equals(request.candidateId());
        boolean grant = eligible && logTail.get().isUpToDate(request.lastLogIndex(), request.lastLogTerm());
        if (grant) {
            if (newer || state.votedFor() == null) {
                persist(new State(request.term(), request.candidateId()));
            }
            if (newer) {
                follow(null);
            }
            resetElectionTimer();
        } else {
            observeTerm(request.term());
        }
        return new RequestVote.Response(state.currentTerm(), grant);
    }

    private void onVoteResponse(String peer, long requestTerm, RequestVote.Response reply) {
        Runnable send;
        synchronized (this) {
            observeTerm(reply.term());
            if (role != NodeRole.CANDIDATE || requestTerm != state.currentTerm()
                    || reply.term() != state.currentTerm() || !reply.voteGranted()) {
                return;
            }
            votes.add(peer);
            if (votes.size() < config.quorum()) {
                return;
            }
            send = becomeLeader();
        }
        send.run();
    }

    private Runnable becomeLeader() {
        role = NodeRole.LEADER;
        leaderId = config.nodeId();
        electionDeadline = 0;
        return prepareHeartbeat();
    }

    private Runnable prepareHeartbeat() {
        heartbeatDeadline = nanoTime.getAsLong() + MILLISECONDS.toNanos(config.heartbeatMs());
        var tail = logTail.get();
        var request = new AppendEntries(state.currentTerm(), config.nodeId(), tail.index(), tail.term(),
                List.of(), 0);
        return () -> peers.forEach(peer -> transport.appendEntries(peer, request, this::onAppendResponse));
    }

    public synchronized AppendEntries.Response onAppendEntries(AppendEntries request) {
        if (request.term() < state.currentTerm() || !peers.contains(request.leaderId())) {
            return new AppendEntries.Response(state.currentTerm(), false);
        }
        if (request.term() > state.currentTerm()) {
            persist(new State(request.term(), null));
        }
        follow(request.leaderId());
        resetElectionTimer();

        var tail = logTail.get();
        boolean matches = (request.prevLogIndex() == 0 && request.prevLogTerm() == 0)
                || (request.prevLogIndex() == tail.index() && request.prevLogTerm() == tail.term());
        return new AppendEntries.Response(state.currentTerm(), matches && request.entries().isEmpty());
    }

    private synchronized void onAppendResponse(AppendEntries.Response response) {
        observeTerm(response.term());
    }

    private void observeTerm(long term) {
        if (term > state.currentTerm()) {
            persist(new State(term, null));
            boolean wasLeader = role == NodeRole.LEADER;
            follow(null);
            // Only a leader lacks an active election timer.
            if (wasLeader) {
                resetElectionTimer();
            }
        }
    }

    private void follow(String leader) {
        role = NodeRole.FOLLOWER;
        leaderId = leader;
        votes.clear();
        heartbeatDeadline = 0;
    }

    private void resetElectionTimer() {
        electionDeadline = nanoTime.getAsLong() + MILLISECONDS.toNanos(electionTimeoutMs.getAsLong());
    }

    private void persist(State next) {
        storage.save(next);
        state = next;
    }
}
