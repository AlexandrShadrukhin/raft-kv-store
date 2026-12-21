package ru.shadrukhin.raft.storage;

import java.util.Objects;

public final class InMemoryRaftStateStorage implements RaftStateStorage {
    private volatile State state = new State(0, null);

    @Override
    public State load() {
        return state;
    }

    @Override
    public void save(State state) {
        this.state = Objects.requireNonNull(state);
    }
}
