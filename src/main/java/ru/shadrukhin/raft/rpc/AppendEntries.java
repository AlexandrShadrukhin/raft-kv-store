package ru.shadrukhin.raft.rpc;

import ru.shadrukhin.raft.kv.Command;

import java.util.List;
import java.util.Objects;

public record AppendEntries(long term, String leaderId, long prevLogIndex, long prevLogTerm,
                            List<Entry> entries, long leaderCommit) {
    public AppendEntries {
        entries = List.copyOf(entries);
    }

    public record Entry(long term, Command command) {
        public Entry {
            Objects.requireNonNull(command);
        }
    }

    public record Response(long term, boolean success) {}
}
