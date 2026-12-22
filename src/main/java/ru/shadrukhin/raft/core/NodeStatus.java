package ru.shadrukhin.raft.core;

import java.util.Set;

public record NodeStatus(String nodeId, long currentTerm, String votedFor, NodeRole role,
                         String leaderId, Set<String> votes, long electionDeadlineNanos,
                         long heartbeatDeadlineNanos, int quorum, long lastLogIndex,
                         long lastLogTerm, long commitIndex, long lastApplied, boolean failed) {
    public NodeStatus {
        votes = Set.copyOf(votes);
    }
}
