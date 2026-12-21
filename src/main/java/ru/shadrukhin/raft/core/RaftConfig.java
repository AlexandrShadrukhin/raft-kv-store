package ru.shadrukhin.raft.core;

import java.util.Set;

public record RaftConfig(String nodeId, Set<String> members, int heartbeatMs,
                         int minElectionMs, int maxElectionMs) {
    public RaftConfig(String nodeId, Set<String> members) {
        this(nodeId, members, 100, 300, 600);
    }

    public RaftConfig {
        members = Set.copyOf(members);
        if (!members.contains(nodeId) || members.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("Expected nonblank members including the local node");
        }
        if (heartbeatMs <= 0 || heartbeatMs >= minElectionMs || minElectionMs > maxElectionMs) {
            throw new IllegalArgumentException("Expected 0 < heartbeat < minElection <= maxElection");
        }
    }

    public int quorum() {
        return members.size() / 2 + 1;
    }
}
