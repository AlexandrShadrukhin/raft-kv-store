package ru.shadrukhin.raft.rpc;

public record RequestVote(long term, String candidateId, long lastLogIndex, long lastLogTerm) {
    public record Response(long term, boolean voteGranted) {}
}
