package ru.shadrukhin.raft.core;

import ru.shadrukhin.raft.rpc.AppendEntries;
import ru.shadrukhin.raft.rpc.RaftTransport;
import ru.shadrukhin.raft.rpc.RequestVote;
import ru.shadrukhin.raft.storage.InMemoryRaftStateStorage;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

final class SimulatedNetwork implements RaftTransport {
    record Message(String from, String to, Object payload, Runnable action) {}

    private final Map<String, RaftNode> nodes = new LinkedHashMap<>();
    private final Map<Long, String> elected = new HashMap<>();
    private final Queue<Message> messages = new ArrayDeque<>();
    private final Set<String> offline = new HashSet<>();
    private Set<String> partition = Set.of();
    private final Map<String, InMemoryRaftStateStorage> stores = new HashMap<>();
    private final Set<String> members;
    private long nowMs;

    SimulatedNetwork(String... ids) {
        members = Set.of(ids);
        for (String id : ids) {
            stores.put(id, new InMemoryRaftStateStorage());
            restart(id);
        }
    }

    void restart(String id) {
        var config = new RaftConfig(id, members);
        nodes.put(id, new RaftNode(config, stores.get(id), this, this::nowNanos, config::minElectionMs));
    }

    long nowNanos() {
        return MILLISECONDS.toNanos(nowMs);
    }

    void advance(long ms) {
        nowMs += ms;
    }

    void tick(String id) {
        if (!offline.contains(id)) {
            nodes.get(id).tick();
            checkElectionSafety();
        }
    }

    RaftNode node(String id) {
        return nodes.get(id);
    }

    NodeStatus status(String id) {
        return nodes.get(id).status();
    }

    void disconnect(String... ids) {
        offline.addAll(Set.of(ids));
    }

    void reconnect(String id) {
        offline.remove(id);
    }

    void partition(String... side) {
        partition = Set.of(side);
    }

    Message take() {
        return messages.remove();
    }

    boolean empty() {
        return messages.isEmpty();
    }

    void deliver(Message message) {
        if (!offline.contains(message.from()) && !offline.contains(message.to())
                && partition.contains(message.from()) == partition.contains(message.to())) {
            message.action().run();
            checkElectionSafety();
        }
    }

    void drain() {
        while (!empty()) {
            deliver(take());
        }
    }

    private void checkElectionSafety() {
        for (var node : nodes.values()) {
            var status = node.status();
            if (status.role() == NodeRole.LEADER) {
                elected.putIfAbsent(status.currentTerm(), status.nodeId());
                assertEquals(elected.get(status.currentTerm()), status.nodeId(), "Two leaders in one term");
            }
        }
    }

    @Override
    public void requestVote(String peer, RequestVote request, Consumer<RequestVote.Response> reply) {
        enqueue(request.candidateId(), peer, request, () -> nodes.get(peer).onRequestVote(request), reply);
    }

    @Override
    public void appendEntries(String peer, AppendEntries request, Consumer<AppendEntries.Response> reply) {
        enqueue(request.leaderId(), peer, request, () -> nodes.get(peer).onAppendEntries(request), reply);
    }

    private <T> void enqueue(String from, String to, Object request, Supplier<T> receive, Consumer<T> reply) {
        if (nodes.containsKey(from)) {
            assertFalse(Thread.holdsLock(nodes.get(from)), "Transport called under node lock");
        }
        messages.add(new Message(from, to, request, () -> {
            T response = receive.get();
            messages.add(new Message(to, from, response, () -> reply.accept(response)));
        }));
    }
}
