package ru.shadrukhin.raft.core;

public record LogPosition(long index, long term) {
    public static final LogPosition EMPTY = new LogPosition(0, 0);

    public boolean isUpToDate(long candidateIndex, long candidateTerm) {
        return candidateTerm > term || (candidateTerm == term && candidateIndex >= index);
    }
}
