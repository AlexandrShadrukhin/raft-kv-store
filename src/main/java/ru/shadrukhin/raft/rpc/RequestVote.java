package ru.shadrukhin.raft.rpc;

public record RequestVote(long term, String candidateId, long lastLogIndex, long lastLogTerm) {
    public RequestVote {
        if (term < 1 || candidateId.isBlank() || lastLogIndex < 0 || lastLogTerm < 0
                || lastLogTerm > term || (lastLogIndex == 0) != (lastLogTerm == 0)) {
            throw new IllegalArgumentException("Invalid RequestVote");
        }
    }

    public record Response(long term, boolean voteGranted) {}
}
