package ru.shadrukhin.raft.core;

import org.junit.jupiter.api.Test;
import ru.shadrukhin.raft.kv.Command;
import ru.shadrukhin.raft.rpc.AppendEntries;
import ru.shadrukhin.raft.rpc.RequestVote;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static ru.shadrukhin.raft.core.NodeRole.*;

class ElectionTest {
    private final SimulatedNetwork net = new SimulatedNetwork("a", "b", "c");

    private static SimulatedNetwork five() {
        return new SimulatedNetwork("a", "b", "c", "d", "e");
    }

    private static void campaign(SimulatedNetwork network, String id) {
        network.advance(300);
        network.tick(id);
        network.drain();
    }

    @Test
    void startsAsFollowerUntilDeadline() {
        net.advance(299);
        net.tick("a");
        assertEquals(FOLLOWER, net.status("a").role());
        assertEquals(0, net.status("a").currentTerm());
        assertNull(net.status("a").leaderId());
        assertNull(net.status("a").votedFor());
        assertTrue(net.empty());
    }

    @Test
    void timeoutStartsNewTermWithSelfVoteAndEmptyLog() {
        net.advance(300);
        net.tick("a");
        var status = net.status("a");
        assertEquals(CANDIDATE, status.role());
        assertEquals(1, status.currentTerm());
        assertEquals("a", status.votedFor());
        assertEquals(Set.of("a"), status.votes());
        assertEquals(new RequestVote(1, "a", 0, 0), net.take().payload());
        assertThrows(UnsupportedOperationException.class, () -> status.votes().add("b"));
    }

    @Test
    void singleNodeWinsImmediately() {
        var single = new SimulatedNetwork("a");
        campaign(single, "a");
        assertEquals(LEADER, single.status("a").role());
        assertEquals("a", single.status("a").leaderId());
        assertEquals(1, single.status("a").currentTerm());
        assertTrue(single.empty());
    }

    @Test
    void majorityInThreeSendsImmediateHeartbeatDespiteLostRequest() {
        net.advance(300);
        net.tick("a");
        net.deliver(net.take());
        net.take(); // Drop the second RequestVote.
        net.deliver(net.take());
        assertEquals(LEADER, net.status("a").role());
        var heartbeat = net.take();
        assertEquals(new AppendEntries(1, "a", 0, 0,
                List.of(new AppendEntries.Entry(1, 1, new Command.NoOp())), 0), heartbeat.payload());
        net.deliver(heartbeat);
        net.drain();
        assertEquals("a", net.status("b").leaderId());
        assertEquals("a", net.status("c").leaderId());
    }

    @Test
    void fiveMembersRequireThreeDistinctVotes() {
        var cluster = five();
        cluster.advance(300);
        cluster.tick("a");
        for (int i = 0; i < 4; i++) {
            cluster.deliver(cluster.take());
        }
        var vote = cluster.take();
        cluster.deliver(vote);
        cluster.deliver(vote);
        assertEquals(2, cluster.status("a").votes().size());
        assertEquals(CANDIDATE, cluster.status("a").role());
        cluster.deliver(cluster.take());
        assertEquals(LEADER, cluster.status("a").role());
        cluster.drain();
    }

    @Test
    void previousTermVoteDoesNotCountInNewElection() {
        net.advance(300);
        net.tick("a");
        net.deliver(net.take());
        net.take();
        var delayed = net.take();
        net.advance(300);
        net.tick("a");
        net.deliver(delayed);
        assertEquals(2, net.status("a").currentTerm());
        assertEquals(Set.of("a"), net.status("a").votes());
        assertEquals(CANDIDATE, net.status("a").role());
    }

    @Test
    void staleRequestCanReturnHigherTermAfterAnotherElection() {
        net.advance(300);
        net.tick("a");
        var delayed = net.take();
        net.take();
        campaign(net, "a");
        assertEquals(LEADER, net.status("a").role());
        assertEquals(2, net.status("a").currentTerm());
        net.disconnect("a");
        campaign(net, "b");
        net.reconnect("a");
        net.deliver(delayed);
        net.drain();
        assertEquals(3, net.status("a").currentTerm());
        assertEquals(FOLLOWER, net.status("a").role());
        assertNull(net.status("a").leaderId());
    }

    @Test
    void periodicHeartbeatsPreventTimeout() {
        campaign(net, "a");
        net.advance(99);
        net.tick("a");
        assertTrue(net.empty());
        net.advance(1);
        for (int i = 0; i < 10; i++) {
            net.tick("a");
            assertFalse(net.empty());
            net.drain();
            net.tick("b");
            net.tick("c");
            assertEquals(FOLLOWER, net.status("b").role());
            assertEquals(1, net.status("c").currentTerm());
            assertTrue(net.empty());
            net.advance(100);
        }
    }

    @Test
    void electsReplacementAfterLeaderDisconnects() {
        campaign(net, "a");
        net.disconnect("a");
        campaign(net, "b");
        assertEquals(LEADER, net.status("b").role());
        assertEquals(2, net.status("b").currentTerm());
        assertEquals("b", net.status("c").leaderId());
    }

    @Test
    void twoFailuresStillPermitElectionInFive() {
        var cluster = five();
        cluster.disconnect("d", "e");
        campaign(cluster, "a");
        assertEquals(LEADER, cluster.status("a").role());
        assertEquals(Set.of("a", "b", "c"), cluster.status("a").votes());
    }

    @Test
    void threeFailuresBlockElectionUntilMajorityReturns() {
        var cluster = five();
        cluster.disconnect("c", "d", "e");
        campaign(cluster, "a");
        campaign(cluster, "a");
        assertEquals(CANDIDATE, cluster.status("a").role());
        assertEquals(2, cluster.status("a").currentTerm());
        assertEquals(Set.of("a", "b"), cluster.status("a").votes());
        cluster.reconnect("c");
        campaign(cluster, "a");
        assertEquals(LEADER, cluster.status("a").role());
        assertEquals(3, cluster.status("a").currentTerm());
    }

    @Test
    void splitVoteEndsWhenOneCandidateTimesOutFirst() {
        net.advance(300);
        for (String id : List.of("a", "b", "c")) {
            net.tick(id);
        }
        net.drain();
        for (String id : List.of("a", "b", "c")) {
            assertEquals(CANDIDATE, net.status(id).role());
            assertEquals(Set.of(id), net.status(id).votes());
        }
        campaign(net, "c");
        assertEquals(LEADER, net.status("c").role());
        assertEquals(2, net.status("c").currentTerm());
    }

    @Test
    void minorityCannotElectAndOldLeaderStepsDownOnHigherTermHeartbeatReply() {
        var cluster = five();
        campaign(cluster, "a");
        cluster.partition("a", "b");
        campaign(cluster, "c");
        assertEquals(LEADER, cluster.status("a").role());
        assertEquals(1, cluster.status("a").currentTerm());
        assertEquals(LEADER, cluster.status("c").role());
        assertEquals(2, cluster.status("c").currentTerm());
        cluster.partition();
        cluster.tick("a");
        cluster.drain();
        assertEquals(FOLLOWER, cluster.status("a").role());
        assertEquals(2, cluster.status("a").currentTerm());
        cluster.advance(100);
        cluster.tick("c");
        cluster.drain();
        assertEquals("c", cluster.status("a").leaderId());
    }

    @Test
    void onlyLargerPartitionCanElect() {
        var cluster = five();
        cluster.partition("a", "b");
        cluster.advance(300);
        cluster.tick("a");
        cluster.tick("c");
        cluster.drain();
        assertEquals(CANDIDATE, cluster.status("a").role());
        assertEquals(FOLLOWER, cluster.status("b").role());
        assertEquals(LEADER, cluster.status("c").role());
    }
}
