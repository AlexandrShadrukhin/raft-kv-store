package ru.shadrukhin.raft.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import ru.shadrukhin.raft.kv.Command;
import ru.shadrukhin.raft.rpc.AppendEntries;
import ru.shadrukhin.raft.rpc.RaftTransport;
import ru.shadrukhin.raft.rpc.RequestVote;
import ru.shadrukhin.raft.storage.InMemoryRaftStateStorage;
import ru.shadrukhin.raft.storage.RaftStateStorage;
import ru.shadrukhin.raft.storage.RaftStateStorage.State;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static ru.shadrukhin.raft.core.NodeRole.*;

class RaftNodeTest {
    private final RaftConfig config = new RaftConfig("a", Set.of("a", "b", "c"));
    private final SimulatedNetwork clock = new SimulatedNetwork();
    private final RaftStateStorage storage = new InMemoryRaftStateStorage();
    private void seedLog(long term) {
        var entries = java.util.stream.LongStream.rangeClosed(1, 7)
                .mapToObj(i -> new AppendEntries.Entry(i, term, new Command.NoOp())).toList();
        assertTrue(node.onAppendEntries(new AppendEntries(term, "b", 0, 0, entries, 0)).success());
    }
    private final RaftNode node = createNode();

    private RaftNode createNode() {
        return new RaftNode(config, storage, clock, clock::nowNanos, () -> 300);
    }

    private static RequestVote vote(long term, String candidate) {
        return new RequestVote(term, candidate, 0, 0);
    }

    private static AppendEntries heartbeat(long term) {
        return new AppendEntries(term, "b", 0, 0, List.of(), 0);
    }

    @Test
    void grantsRepeatVoteAndResetsTimerButRejectsAnotherCandidate() {
        assertTrue(node.onRequestVote(vote(1, "b")).voteGranted());
        clock.advance(250);
        assertTrue(node.onRequestVote(vote(1, "b")).voteGranted());
        clock.advance(100);
        assertFalse(node.onRequestVote(vote(1, "c")).voteGranted());
        node.tick();
        assertEquals(FOLLOWER, node.status().role());
        assertEquals(MILLISECONDS.toNanos(550), node.status().electionDeadlineNanos());
        assertEquals("b", node.status().votedFor());
    }

    @Test
    void staleVoteReturnsCurrentTermWithoutReset() {
        node.onRequestVote(vote(5, "b"));
        var before = node.status();
        clock.advance(120);
        assertEquals(new RequestVote.Response(5, false), node.onRequestVote(vote(4, "b")));
        assertEquals(before, node.status());
    }

    @Test
    void higherTermRejectionsDoNotStarveElections() {
        seedLog(2);
        for (long term = 3; term <= 5; term++) {
            clock.advance(100);
            assertFalse(node.onRequestVote(vote(term, "b")).voteGranted());
            assertEquals(new State(term, null, node.log(), 0), storage.load());
        }
        node.tick();
        assertEquals(CANDIDATE, node.status().role());
        assertEquals(6, node.status().currentTerm());
        assertEquals(new RequestVote(6, "a", 7, 2), clock.take().payload());
    }

    @ParameterizedTest
    @CsvSource({"100,3,false", "6,4,false", "7,4,true", "8,4,true", "1,5,true"})
    void comparesLastTermBeforeIndex(long index, long term, boolean expected) {
        seedLog(4);
        var response = node.onRequestVote(new RequestVote(6, "b", index, term));
        assertEquals(new RequestVote.Response(6, expected), response);
    }

    @Test
    void candidateFollowsSameTermHeartbeatWithoutForgettingVote() {
        clock.advance(300);
        node.tick();
        clock.advance(200);
        assertTrue(node.onAppendEntries(heartbeat(1)).success());
        assertEquals(FOLLOWER, node.status().role());
        assertEquals("b", node.status().leaderId());
        assertEquals("a", node.status().votedFor());
        assertTrue(node.status().votes().isEmpty());
        assertFalse(node.onRequestVote(vote(1, "c")).voteGranted());
        assertEquals(new State(1, "a"), storage.load());
        assertEquals(MILLISECONDS.toNanos(800), node.status().electionDeadlineNanos());
    }

    @Test
    void higherHeartbeatClearsOldVoteAndPersistsTerm() {
        node.onRequestVote(vote(1, "c"));
        assertTrue(node.onAppendEntries(heartbeat(2)).success());
        assertEquals(new State(2, null), storage.load());
        assertEquals("b", node.status().leaderId());
    }

    @Test
    void oldHeartbeatDoesNotPostponeElection() {
        node.onRequestVote(vote(3, "c"));
        clock.advance(299);
        assertEquals(new AppendEntries.Response(3, false), node.onAppendEntries(heartbeat(2)));
        clock.advance(1);
        node.tick();
        assertEquals(CANDIDATE, node.status().role());
        assertEquals(4, node.status().currentTerm());
    }

    @Test
    void rejectsMissingPredecessorButRecognizesLeader() {
        clock.advance(250);
        var request = new AppendEntries(3, "c", 1, 2, List.of(), 0);
        assertFalse(node.onAppendEntries(request).success());
        assertEquals("c", node.status().leaderId());
        assertEquals(MILLISECONDS.toNanos(550), node.status().electionDeadlineNanos());
    }

    @Test
    void cannotAcknowledgeConflictingSameTermEntryOrMutateRpc() {
        var entries = new ArrayList<>(List.of(new AppendEntries.Entry(1, 1, new Command.NoOp())));
        var request = new AppendEntries(1, "b", 0, 0, entries, 0);
        entries.clear();
        assertThrows(UnsupportedOperationException.class, () -> request.entries().clear());
        assertTrue(node.onAppendEntries(request).success());
        assertEquals(request.entries(), storage.load().log());
        var conflict = new AppendEntries.Entry(1, 1, new Command.Delete("a"));
        assertFalse(node.onAppendEntries(new AppendEntries(1, "b", 0, 0, List.of(conflict), 0)).success());
        assertTrue(node.onAppendEntries(heartbeat(1)).success());
    }

    @Test
    void recreatedNodeRetainsVoteButStartsAsFollower() {
        long term = Integer.MAX_VALUE + 10L;
        assertTrue(node.onRequestVote(vote(term, "c")).voteGranted());
        assertEquals(new State(term, "c"), storage.load());
        var restarted = createNode();
        assertEquals(FOLLOWER, restarted.status().role());
        assertEquals(term, restarted.status().currentTerm());
        assertEquals("c", restarted.status().votedFor());
        assertFalse(restarted.onRequestVote(vote(term, "b")).voteGranted());
        assertTrue(restarted.onRequestVote(vote(term, "c")).voteGranted());
    }

    @Test
    void savesSelfVoteBeforeEveryOutboundRequest() {
        var sent = new ArrayList<String>();
        var transport = new RaftTransport() {
            @Override
            public void requestVote(String peer, RequestVote request, Consumer<RequestVote.Response> reply) {
                assertEquals(new State(request.term(), request.candidateId()), storage.load());
                sent.add(peer);
            }

            @Override
            public void appendEntries(String peer, AppendEntries request, Consumer<AppendEntries.Response> reply) {
                fail("No quorum");
            }
        };
        var candidate = new RaftNode(config, storage, transport, clock::nowNanos, () -> 300);
        clock.advance(300);
        candidate.tick();
        clock.advance(300);
        candidate.tick();
        assertEquals(4, sent.size());
        assertEquals(new State(2, "a"), storage.load());
    }

    @Test
    void failureToSaveVotePreventsReplyAndCampaign() {
        var failing = new RaftStateStorage() {
            public State load() {
                return new State(1, null);
            }

            public void save(State state) {
                throw new IllegalStateException("Storage unavailable");
            }
        };
        var voter = new RaftNode(config, failing, clock, clock::nowNanos, () -> 300);
        assertThrows(IllegalStateException.class, () -> voter.onRequestVote(vote(1, "c")));
        assertNull(voter.status().votedFor());
        clock.advance(300);
        assertThrows(IllegalStateException.class, voter::tick);
        assertTrue(clock.empty());
        assertEquals(1, voter.status().currentTerm());
    }

    @Test
    void drawsNewTimeoutForEveryRound() {
        var timeouts = List.of(600L, 350L, 420L).iterator();
        var candidate = new RaftNode(config, storage, clock, clock::nowNanos, timeouts::next);
        clock.advance(600);
        candidate.tick();
        assertEquals(MILLISECONDS.toNanos(950), candidate.status().electionDeadlineNanos());
        clock.advance(350);
        candidate.tick();
        assertEquals(MILLISECONDS.toNanos(1370), candidate.status().electionDeadlineNanos());
    }

    @Test
    void rejectsInvalidConfigAndFreezesMembership() {
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig("a", Set.of("b")));
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig("a", Set.of("a"), 50, 50, 60));
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig("a", Set.of("a"), 10, 70, 60));
        assertThrows(UnsupportedOperationException.class, () -> config.members().remove("c"));
        assertEquals(3, new RaftConfig("a", Set.of("a", "b", "c", "d")).quorum());
    }
}
