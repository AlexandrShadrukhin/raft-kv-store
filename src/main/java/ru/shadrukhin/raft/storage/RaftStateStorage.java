package ru.shadrukhin.raft.storage;

public interface RaftStateStorage {
    record State(long currentTerm, String votedFor) {}

    State load();

    /** Atomically replace both fields before returning, or throw on failure. */
    void save(State state);
}
