package ru.shadrukhin.raft.core;

import ru.shadrukhin.raft.kv.Command;
import ru.shadrukhin.raft.kv.KeyValueStateMachine;
import ru.shadrukhin.raft.rpc.AppendEntries;
import ru.shadrukhin.raft.rpc.AppendEntries.Entry;
import ru.shadrukhin.raft.rpc.RaftTransport;
import ru.shadrukhin.raft.rpc.RequestVote;
import ru.shadrukhin.raft.storage.RaftStateStorage;
import ru.shadrukhin.raft.storage.RaftStateStorage.State;

import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static ru.shadrukhin.raft.core.NodeRole.*;

public final class RaftNode {
    private static final System.Logger LOG = System.getLogger(RaftNode.class.getName());
    private static final int BATCH = 32;
    private final RaftConfig config;
    private final RaftStateStorage storage;
    private final RaftTransport transport;
    private final LongSupplier nanoTime;
    private final LongSupplier electionTimeoutMs;
    private final List<String> peers;
    private final KeyValueStateMachine machine = new KeyValueStateMachine();
    private final Set<String> votes = new HashSet<>();
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();

    private State state;
    private NodeRole role = FOLLOWER;
    private String leaderId;
    private long electionDeadline;
    private long heartbeatDeadline;
    private long lastApplied;
    private boolean failed;

    public RaftNode(RaftConfig config, RaftStateStorage storage, RaftTransport transport) {
        this(config, storage, transport, System::nanoTime,
                () -> ThreadLocalRandom.current().nextLong(config.minElectionMs(), config.maxElectionMs() + 1L));
    }

    public RaftNode(RaftConfig config, RaftStateStorage storage, RaftTransport transport,
                    LongSupplier nanoTime, LongSupplier electionTimeoutMs) {
        this.config = config;
        this.storage = storage;
        this.transport = transport;
        this.nanoTime = nanoTime;
        this.electionTimeoutMs = electionTimeoutMs;
        peers = config.members().stream().filter(id -> !id.equals(config.nodeId())).sorted().toList();
        state = storage.load();
        applyCommitted();
        resetElectionTimer();
        event("recovered follower log=" + state.log().size() + " applied=" + lastApplied);
    }

    private void event(String message) {
        LOG.log(System.Logger.Level.INFO, config.nodeId() + " term=" + state.currentTerm() + " " + message);
    }

    public synchronized NodeStatus status() {
        return new NodeStatus(config.nodeId(), state.currentTerm(), state.votedFor(), role,
                leaderId, votes, electionDeadline, heartbeatDeadline, config.quorum(), state.log().size(),
                state.termAt(state.log().size()), state.commitIndex(), lastApplied, failed);
    }

    public synchronized List<Entry> log() {
        return state.log();
    }

    public synchronized Map<String, String> localState() {
        return machine.snapshot();
    }

    public void tick() {
        Runnable send;
        synchronized (this) {
            ensureHealthy();
            long now = nanoTime.getAsLong();
            if (role == LEADER) {
                if (now - heartbeatDeadline < 0) return;
                send = broadcast();
            } else {
                if (now - electionDeadline < 0) return;
                send = startElection();
            }
        }
        send.run();
    }

    private LogPosition tail() {
        int last = state.log().size();
        return new LogPosition(last, state.termAt(last));
    }

    private Runnable startElection() {
        persist(state.vote(Math.incrementExact(state.currentTerm()), config.nodeId()));
        role = CANDIDATE;
        leaderId = null;
        votes.clear();
        votes.add(config.nodeId());
        resetElectionTimer();
        event("candidate, voted for self");
        if (votes.size() >= config.quorum()) return becomeLeader();
        var tail = tail();
        var request = new RequestVote(state.currentTerm(), config.nodeId(), tail.index(), tail.term());
        return () -> peers.forEach(peer -> transport.requestVote(peer, request,
                reply -> onVoteResponse(peer, request.term(), reply)));
    }

    public synchronized RequestVote.Response onRequestVote(RequestVote request) {
        ensureHealthy();
        if (request.term() < state.currentTerm() || !peers.contains(request.candidateId())) {
            return new RequestVote.Response(state.currentTerm(), false);
        }
        boolean newer = request.term() > state.currentTerm();
        boolean eligible = newer || state.votedFor() == null || state.votedFor().equals(request.candidateId());
        boolean grant = eligible && tail().isUpToDate(request.lastLogIndex(), request.lastLogTerm());
        if (grant) {
            if (newer || state.votedFor() == null) {
                persist(state.vote(request.term(), request.candidateId()));
                event("vote for " + request.candidateId());
            }
            if (newer) follow(null);
            resetElectionTimer();
        } else {
            observeTerm(request.term());
        }
        return new RequestVote.Response(state.currentTerm(), grant);
    }

    private void onVoteResponse(String peer, long requestTerm, RequestVote.Response reply) {
        Runnable send;
        synchronized (this) {
            if (failed) return;
            observeTerm(reply.term());
            if (role != CANDIDATE || requestTerm != state.currentTerm()
                    || reply.term() != state.currentTerm() || !reply.voteGranted()) return;
            votes.add(peer);
            if (votes.size() < config.quorum()) return;
            send = becomeLeader();
        }
        send.run();
    }

    private Runnable becomeLeader() {
        role = LEADER;
        leaderId = config.nodeId();
        electionDeadline = 0;
        for (String peer : peers) {
            nextIndex.put(peer, state.log().size() + 1L);
            matchIndex.put(peer, 0L);
        }
        event("leader votes=" + votes);
        append(new Command.NoOp());
        return broadcast();
    }

    private Entry append(Command command) {
        var entries = new ArrayList<>(state.log());
        Entry entry = new Entry(entries.size() + 1L, state.currentTerm(), command);
        entries.add(entry);
        persist(new State(state.currentTerm(), state.votedFor(), entries, state.commitIndex()));
        event("append index=" + entry.index() + " " + command.getClass().getSimpleName());
        if (config.quorum() == 1) advanceCommit();
        return entry;
    }

    // Capture immutable messages under the monitor, dispatch only after releasing it.
    private Runnable broadcast() {
        heartbeatDeadline = nanoTime.getAsLong() + MILLISECONDS.toNanos(config.heartbeatMs());
        var sends = peers.stream().map(this::replicate).toList();
        return () -> sends.forEach(Runnable::run);
    }

    private Runnable replicate(String peer) {
        int previous = Math.toIntExact(nextIndex.get(peer) - 1);
        var entries = state.log().subList(previous, Math.min(state.log().size(), previous + BATCH));
        var request = new AppendEntries(state.currentTerm(), config.nodeId(), previous,
                state.termAt(previous), entries, state.commitIndex());
        return () -> transport.appendEntries(peer, request, reply -> onAppendResponse(peer, request, reply));
    }

    public synchronized AppendEntries.Response onAppendEntries(AppendEntries request) {
        ensureHealthy();
        if (request.term() < state.currentTerm() || !peers.contains(request.leaderId())) {
            return new AppendEntries.Response(state.currentTerm(), false);
        }
        if (request.term() > state.currentTerm()) persist(state.vote(request.term(), null));
        follow(request.leaderId());
        resetElectionTimer();

        var rejected = new AppendEntries.Response(state.currentTerm(), false);
        long previous = request.prevLogIndex();
        if (previous > state.log().size() || state.termAt(previous) != request.prevLogTerm()) return rejected;

        List<Entry> log = state.log();
        int offset = (int) previous;
        for (int i = 0; i < request.entries().size(); i++, offset++) {
            var entry = request.entries().get(i);
            if (offset < log.size()) {
                var local = log.get(offset);
                if (local.equals(entry)) continue;
                if (entry.index() <= state.commitIndex() || local.term() == entry.term()) return rejected;
                event("conflict at " + entry.index());
            }
            log = new ArrayList<>(log.subList(0, offset));
            log.addAll(request.entries().subList(i, request.entries().size()));
            break;
        }
        long matched = previous + request.entries().size();
        long commit = Math.max(state.commitIndex(), Math.min(request.leaderCommit(), matched));
        if (log != state.log() || commit != state.commitIndex()) {
            persist(new State(state.currentTerm(), state.votedFor(), log, commit));
            applyCommitted();
        }
        return new AppendEntries.Response(state.currentTerm(), true);
    }

    private void onAppendResponse(String peer, AppendEntries sent, AppendEntries.Response response) {
        Runnable retry;
        synchronized (this) {
            if (failed) return;
            observeTerm(response.term());
            if (role != LEADER || sent.term() != state.currentTerm() || response.term() != sent.term()) return;
            long matched = matchIndex.get(peer);
            if (response.success()) {
                long end = sent.prevLogIndex() + sent.entries().size();
                if (end <= matched) return;
                matchIndex.put(peer, end);
                nextIndex.put(peer, end + 1);
                advanceCommit();
                if (end == state.log().size()) return;
            } else {
                if (sent.prevLogIndex() <= matched || sent.prevLogIndex() + 1 != nextIndex.get(peer)) return;
                nextIndex.put(peer, sent.prevLogIndex());
            }
            retry = replicate(peer);
        }
        retry.run();
    }

    private void advanceCommit() {
        var indices = new ArrayList<>(matchIndex.values());
        indices.add((long) state.log().size());
        indices.sort(Comparator.reverseOrder());
        long index = indices.get(config.quorum() - 1);
        if (index > state.commitIndex() && state.termAt(index) == state.currentTerm()) {
            persist(new State(state.currentTerm(), state.votedFor(), state.log(), index));
            applyCommitted();
        }
    }

    private synchronized void applyCommitted() {
        long before = lastApplied;
        while (lastApplied < state.commitIndex()) {
            machine.apply(state.log().get((int) lastApplied).command());
            lastApplied++;
        }
        if (lastApplied != before) {
            event("commit=" + state.commitIndex() + " applied=" + (before + 1) + ".." + lastApplied);
            notifyAll();
        }
    }

    public static final class NotLeader extends IllegalStateException {}

    Entry propose(Command command) {
        Entry entry;
        Runnable send;
        synchronized (this) {
            ensureHealthy();
            if (role != LEADER) throw new NotLeader();
            entry = append(command);
            send = broadcast();
        }
        send.run();
        return entry;
    }

    public void write(Command command, long timeoutMs) throws TimeoutException, InterruptedException {
        execute(command, null, timeoutMs);
    }

    public Optional<String> read(String key, long timeoutMs) throws TimeoutException, InterruptedException {
        Command.validateKey(key);
        return execute(new Command.NoOp(), key, timeoutMs);
    }

    private Optional<String> execute(Command command, String key, long timeoutMs)
            throws TimeoutException, InterruptedException {
        long deadline = System.nanoTime() + MILLISECONDS.toNanos(timeoutMs);
        Entry entry = propose(command);
        synchronized (this) {
            while (true) {
                ensureHealthy();
                if (role != LEADER || entry.term() != state.currentTerm()) throw new NotLeader();
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) throw new TimeoutException();
                if (lastApplied >= entry.index()) return key == null ? Optional.empty() : machine.get(key);
                NANOSECONDS.timedWait(this, remaining);
            }
        }
    }

    private void observeTerm(long term) {
        if (term > state.currentTerm()) {
            persist(state.vote(term, null));
            boolean wasLeader = role == LEADER;
            follow(null);
            if (wasLeader) resetElectionTimer();
        }
    }

    private void follow(String leader) {
        if (role != FOLLOWER || !Objects.equals(leader, leaderId)) event("follower leader=" + leader);
        if (role == LEADER) notifyAll();
        role = FOLLOWER;
        leaderId = leader;
        votes.clear();
        heartbeatDeadline = 0;
    }

    private void resetElectionTimer() {
        electionDeadline = nanoTime.getAsLong() + MILLISECONDS.toNanos(electionTimeoutMs.getAsLong());
    }

    private void ensureHealthy() {
        if (failed) throw new IllegalStateException("Storage failed, restart required");
    }

    private void persist(State next) {
        try {
            storage.save(next);
        } catch (RuntimeException e) {
            failed = true;
            follow(null);
            notifyAll();
            LOG.log(System.Logger.Level.ERROR, config.nodeId() + " storage failure", e);
            throw e;
        }
        long oldTerm = state.currentTerm();
        state = next;
        if (oldTerm != next.currentTerm()) event("new term");
    }
}
