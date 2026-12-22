package ru.shadrukhin.raft.storage;

import ru.shadrukhin.raft.rpc.AppendEntries.Entry;
import java.util.List;

public interface RaftStateStorage {
    record State(long currentTerm, String votedFor, List<Entry> log, long commitIndex) {
        public State(long term, String vote) {
            this(term, vote, List.of(), 0);
        }

        public State {
            log = List.copyOf(log);
            if (currentTerm < 0 || commitIndex < 0 || commitIndex > log.size()
                    || votedFor != null && (votedFor.isBlank() || currentTerm == 0)) {
                throw new IllegalArgumentException("Invalid Raft state");
            }
            long previous = 0;
            for (int i = 0; i < log.size(); i++) {
                Entry entry = log.get(i);
                if (entry.index() != i + 1L || entry.term() < previous || entry.term() > currentTerm) {
                    throw new IllegalArgumentException("Invalid log at " + entry.index());
                }
                previous = entry.term();
            }
        }

        public State vote(long term, String candidate) {
            return new State(term, candidate, log, commitIndex);
        }

        public long termAt(long index) {
            return index == 0 ? 0 : log.get(Math.toIntExact(index - 1)).term();
        }
    }

    State load();
    void save(State state);
}
