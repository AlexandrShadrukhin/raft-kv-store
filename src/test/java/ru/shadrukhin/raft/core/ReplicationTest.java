package ru.shadrukhin.raft.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import ru.shadrukhin.raft.kv.Command;
import ru.shadrukhin.raft.kv.KeyValueStateMachine;
import ru.shadrukhin.raft.rpc.AppendEntries;
import ru.shadrukhin.raft.rpc.AppendEntries.Entry;
import ru.shadrukhin.raft.rpc.RaftTransport;
import ru.shadrukhin.raft.rpc.RequestVote;
import ru.shadrukhin.raft.storage.InMemoryRaftStateStorage;
import ru.shadrukhin.raft.storage.RaftStateStorage.State;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.*;
import static ru.shadrukhin.raft.core.NodeRole.*;

class ReplicationTest {
    private final String[] ids = {"a","b","c","d","e"};
    private final SimulatedNetwork net = new SimulatedNetwork(ids);
    private final Command.Put put = new Command.Put("x","первый");

    private void round(String id) {
        net.advance(300);
        net.tick(id);
        net.drain();
    }

    private void submit(String leader, Command command) {
        net.node(leader).propose(command);
        net.drain();
        round(leader);
    }

    private void synced(String id, Map<String,String> expected) {
        for (String peer : ids) {
            assertEquals(net.node(id).log(), net.node(peer).log());
            assertEquals(net.node(id).log().size(), net.status(peer).commitIndex());
            assertEquals(net.status(peer).commitIndex(), net.status(peer).lastApplied());
            assertEquals(expected, net.node(peer).localState());
        }
    }

    @Test
    void replicateOverwriteAndDelete() {
        round("a");
        submit("a", put);
        synced("a", Map.of("x","первый"));
        submit("a", new Command.Put("x","2"));
        synced("a", Map.of("x","2"));
        submit("a", new Command.Delete("x"));
        synced("a", Map.of());
    }

    @Test
    void minorityTimeoutAndCatchUpAfterQuorumReturns() {
        round("a");
        net.disconnect("c","d","e");
        assertThrows(TimeoutException.class, () -> net.node("a").write(put, 0));
        net.drain();
        assertThrows(TimeoutException.class, () -> net.node("a").read("x", 0));
        net.drain();
        assertEquals(1, net.status("a").commitIndex());
        assertTrue(net.node("a").localState().isEmpty());
        net.reconnect("c");
        round("a");
        assertEquals(3, net.status("a").commitIndex());
        net.reconnect("d");
        net.reconnect("e");
        round("a");
        synced("a", Map.of("x","первый"));
    }

    @Test
    void conflictingUncommittedMinoritySuffixIsReplaced() {
        round("a");
        submit("a", put);
        net.partition("a","b");
        submit("a", new Command.Put("x","minority"));
        assertEquals("первый", net.node("a").localState().get("x"));
        round("c");
        assertEquals(LEADER, net.status("c").role());
        submit("c", new Command.Put("y","majority"));
        net.partition();
        round("c");
        round("c");
        synced("c", Map.of("x","первый","y","majority"));
    }

    @Test
    void restartWholeClusterThenElectWithOneFollowerDown() {
        round("a");
        submit("a", put);
        for (String id : ids) {
            net.restart(id);
            assertEquals(FOLLOWER, net.status(id).role());
        }
        synced("a", Map.of("x","первый"));
        net.disconnect("a");
        round("b");
        submit("b", new Command.Delete("x"));
        net.reconnect("a");
        round("b");
        synced("b", Map.of());
    }

    @Test
    void repeatedAndShortAppendCannotCommitLocalSuffixOrRewriteCommittedEntry() {
        var follower = net.node("a");
        var entries = List.of(new Entry(1,1,put),new Entry(2,1,new Command.Delete("x")));
        var request = new AppendEntries(1,"b",0,0,entries,1);
        assertTrue(follower.onAppendEntries(request).success());
        assertTrue(follower.onAppendEntries(request).success());
        assertFalse(follower.onAppendEntries(new AppendEntries(2,"c",1,2,List.of(),2)).success());
        assertTrue(follower.onAppendEntries(new AppendEntries(2,"c",1,1,List.of(),2)).success());
        var bad = new Entry(1,2,new Command.NoOp());
        assertFalse(follower.onAppendEntries(new AppendEntries(2,"c",0,0,List.of(bad),2)).success());
        assertEquals(1, follower.status().commitIndex());
        assertEquals(entries, follower.log());
        net.restart("a");
        assertEquals(Map.of("x","первый"), net.node("a").localState());
    }

    @Test
    void majorityOfOldTermWaitsForCurrentTermAndStaleFailureCannotRollBack() {
        var store = new InMemoryRaftStateStorage();
        var prefix = LongStream.rangeClosed(1, 32).mapToObj(i -> new Entry(i,1,put)).toList();
        store.save(new State(1,null,prefix,0));
        var wire = new SimulatedNetwork();
        var responses = new ArrayList<Consumer<AppendEntries.Response>>();
        var requests = new ArrayList<AppendEntries>();
        var transport = new RaftTransport() {
            public void requestVote(String peer, RequestVote r, Consumer<RequestVote.Response> reply) {
                reply.accept(new RequestVote.Response(r.term(), true));
            }
            public void appendEntries(String peer, AppendEntries r, Consumer<AppendEntries.Response> reply) {
                responses.add(reply);
                requests.add(r);
            }
        };
        var leader = new RaftNode(new RaftConfig("a", Set.of("a","b")), store, transport,
                wire::nowNanos, () -> 300);
        wire.advance(300);
        leader.tick();
        for (int i=0; i<32; i++) responses.get(i).accept(new AppendEntries.Response(2,false));
        assertEquals(prefix, requests.getLast().entries());
        responses.getLast().accept(new AppendEntries.Response(2,true));
        assertEquals(0, leader.status().commitIndex());
        responses.getLast().accept(new AppendEntries.Response(2,true));
        assertEquals(33, leader.status().commitIndex());
        responses.getFirst().accept(new AppendEntries.Response(2,false));
        responses.get(32).accept(new AppendEntries.Response(2,true));
        wire.advance(100);
        leader.tick();
        assertEquals(33, requests.getLast().prevLogIndex());
        responses.getFirst().accept(new AppendEntries.Response(3,false));
        assertEquals(FOLLOWER, leader.status().role());
    }

    @Test
    void lossOfLeadershipWakesWaitingClient() throws Exception {
        var ready = new CountDownLatch(1);
        var transport = new RaftTransport() {
            public void requestVote(String peer, RequestVote r, Consumer<RequestVote.Response> reply) {
                reply.accept(new RequestVote.Response(r.term(), true));
            }
            public void appendEntries(String peer, AppendEntries r, Consumer<AppendEntries.Response> reply) {
                if (r.entries().size() == 2) ready.countDown();
            }
        };
        var node = new RaftNode(new RaftConfig("a", Set.of("a","b")), new InMemoryRaftStateStorage(),
                transport, net::nowNanos, () -> 300);
        net.advance(300);
        node.tick();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var pending = pool.submit(() -> node.read("x",10000));
            assertTrue(ready.await(2,TimeUnit.SECONDS));
            node.onAppendEntries(new AppendEntries(2,"b",0,0,List.of(),0));
            var error = assertThrows(ExecutionException.class, () -> pending.get(2,TimeUnit.SECONDS));
            assertInstanceOf(RaftNode.NotLeader.class, error.getCause());
        }
    }

    @Test
    void concurrentWritesAndReadBarrierOnSingleNode() throws Exception {
        var single = new SimulatedNetwork("s");
        single.advance(300);
        single.tick("s");
        var node = single.node("s");
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var writes = new ArrayList<Future<?>>();
            for (int i=0;i<40;i++) {
                String key = "k"+i;
                writes.add(pool.submit(() -> {
                    node.write(new Command.Put(key,key),5000);
                    return null;
                }));
            }
            for (var future : writes) future.get();
        }
        assertEquals(40, node.localState().size());
        assertEquals("k7",node.read("k7",5000).orElseThrow());
        assertEquals(42,node.status().lastApplied());
    }

    @Test
    void delayedMinorityAppendCannotUndoNewLeaderAfterRestart() {
        round("a");
        submit("a", put);
        net.partition("a","b");
        net.node("a").propose(new Command.Delete("x"));
        var delayed = net.take();
        assertEquals("b", delayed.to());
        net.drain();
        round("c");
        submit("c", new Command.Put("x","majority"));
        net.partition();
        round("c");
        round("c");
        net.restart("b");
        net.deliver(delayed);
        net.deliver(delayed);
        net.drain();
        synced("c", Map.of("x","majority"));
    }

    @Test
    void readWaitsForItsOwnBarrierEvenAfterEarlierWriteCommits() throws Exception {
        var requests = new LinkedBlockingQueue<Consumer<AppendEntries.Response>>();
        var transport = new RaftTransport() {
            public void requestVote(String peer, RequestVote r, Consumer<RequestVote.Response> reply) {
                reply.accept(new RequestVote.Response(r.term(), true));
            }
            public void appendEntries(String peer, AppendEntries r, Consumer<AppendEntries.Response> reply) {
                requests.add(reply);
            }
        };
        var node = new RaftNode(new RaftConfig("a", Set.of("a","b")), new InMemoryRaftStateStorage(),
                transport, net::nowNanos, () -> 300);
        net.advance(300);
        node.tick();
        var ok = new AppendEntries.Response(1,true);
        requests.remove().accept(ok);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var write = pool.submit(() -> { node.write(put,5000); return true; });
            var ack = requests.poll(2,TimeUnit.SECONDS);
            assertNotNull(ack);
            assertFalse(write.isDone());
            var read = pool.submit(() -> node.read("x",5000));
            var barrier = requests.poll(2,TimeUnit.SECONDS);
            assertNotNull(barrier);
            ack.accept(ok);
            ack.accept(ok);
            assertTrue(write.get(2,TimeUnit.SECONDS));
            assertEquals(2,node.status().lastApplied());
            assertFalse(read.isDone());
            barrier.accept(ok);
            assertEquals(Optional.of("первый"),read.get(2,TimeUnit.SECONDS));
            assertEquals(3,node.status().lastApplied());
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {713, 9876, 20261222})
    void invariantsUnderFaults(long seed) {
        var random = new Random(seed);
        var held = new ArrayList<SimulatedNetwork.Message>();
        var committed = new HashMap<Long, Entry>();
        var leaders = new HashMap<Long,List<Entry>>();
        var matching = new HashMap<LogPosition,List<Entry>>();
        round("a");
        for (int i=0; i<500; i++) {
            String id = ids[random.nextInt(ids.length)];
            if (i%60==0) net.partition("a","b");
            if (i%60==20) net.partition();
            net.advance(random.nextInt(60));
            if (net.status(id).role()==LEADER && random.nextBoolean()) {
                net.node(id).propose(new Command.Put("k"+(i%4),""+i));
            } else net.tick(id);
            while (!net.empty()) held.add(net.take());
            for (int n=0;n<6 && !held.isEmpty();n++) {
                var message = held.remove(random.nextInt(held.size()));
                if (random.nextInt(6)!=0) net.deliver(message);
                if (random.nextInt(8)==0) held.add(message);
            }
            for (String peer : ids) {
                var s = net.status(peer);
                var log = net.node(peer).log();
                if (s.role()==LEADER) {
                    var old = leaders.put(s.currentTerm(),log);
                    if (old != null) assertEquals(old, log.subList(0,old.size()));
                    for (var e : committed.values()) {
                        if (e.term()<s.currentTerm()) assertEquals(e,log.get((int)e.index()-1));
                    }
                }
                var expected = new KeyValueStateMachine();
                for (var e : log) {
                    var prefix = log.subList(0,(int)e.index());
                    var prior = matching.putIfAbsent(new LogPosition(e.index(),e.term()),prefix);
                    if (prior!=null) assertEquals(prior,prefix);
                    if (e.index()<=s.commitIndex()) {
                        committed.putIfAbsent(e.index(),e);
                        assertEquals(committed.get(e.index()),e);
                        expected.apply(e.command());
                    }
                }
                assertEquals(s.commitIndex(),s.lastApplied());
                assertEquals(expected.snapshot(),net.node(peer).localState());
            }
        }
        assertTrue(leaders.size()>1);
        assertTrue(committed.size()>1);
    }
}
