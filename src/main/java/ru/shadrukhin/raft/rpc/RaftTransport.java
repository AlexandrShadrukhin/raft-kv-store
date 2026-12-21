package ru.shadrukhin.raft.rpc;

import java.util.function.Consumer;

/** Enqueue without waiting for a reply. A lost message need not invoke its callback. */
public interface RaftTransport {
    void requestVote(String peer, RequestVote request, Consumer<RequestVote.Response> reply);

    void appendEntries(String peer, AppendEntries request, Consumer<AppendEntries.Response> reply);
}
