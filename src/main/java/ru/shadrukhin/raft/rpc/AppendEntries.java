package ru.shadrukhin.raft.rpc;

import ru.shadrukhin.raft.kv.Command;

import java.util.List;
import java.util.Objects;

public record AppendEntries(long term, String leaderId, long prevLogIndex, long prevLogTerm,
                            List<Entry> entries, long leaderCommit) {
    public AppendEntries {
        entries = List.copyOf(entries);
        if (term < 1 || leaderId.isBlank() || prevLogIndex < 0 || prevLogTerm < 0
                || prevLogTerm > term || leaderCommit < 0) {
            throw new IllegalArgumentException("Invalid AppendEntries");
        }
        long index = prevLogIndex;
        long previous = prevLogTerm;
        for (Entry entry : entries) {
            if (entry.index() != ++index || entry.term() < previous || entry.term() > term) {
                throw new IllegalArgumentException("Invalid entry sequence");
            }
            previous = entry.term();
        }
    }

    public record Entry(long index, long term, Command command) {
        public Entry {
            Objects.requireNonNull(command);
            if (index < 1 || term < 1) {
                throw new IllegalArgumentException("Invalid entry position");
            }
        }
    }

    public record Response(long term, boolean success) {}
}
