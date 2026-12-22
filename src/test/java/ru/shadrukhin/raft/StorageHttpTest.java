package ru.shadrukhin.raft;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.shadrukhin.raft.core.RaftConfig;
import ru.shadrukhin.raft.core.RaftNode;
import ru.shadrukhin.raft.http.HttpTransport;
import ru.shadrukhin.raft.http.NodeServer;
import ru.shadrukhin.raft.kv.Command;
import ru.shadrukhin.raft.rpc.AppendEntries;
import ru.shadrukhin.raft.rpc.AppendEntries.Entry;
import ru.shadrukhin.raft.rpc.RequestVote;
import ru.shadrukhin.raft.storage.FileRaftStateStorage;
import ru.shadrukhin.raft.storage.RaftStateStorage.State;

import java.io.File;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static ru.shadrukhin.raft.Json.MAPPER;
import static ru.shadrukhin.raft.core.NodeRole.FOLLOWER;

class StorageHttpTest {
    @TempDir Path dir;
    final Set<String> members = Set.of("a","b");
    final Entry first = new Entry(1,1,new Command.Put("город","Москва"));
    final State state = new State(2,"b",List.of(first,new Entry(2,2,new Command.Delete("город"))),1);

    private FileRaftStateStorage open() throws Exception {
        return new FileRaftStateStorage(dir,"a",members);
    }

    @Test
    void uncertainInitializationMarkerCannotResetVote() throws Exception {
        var marker = dir.resolve("initialized");
        Files.createSymbolicLink(marker, marker);
        try (var disk = open()) {
            assertThrows(IllegalStateException.class,disk::load);
            assertFalse(Files.exists(dir.resolve("state.bin")));
        }
    }

    @Test
    void injectedDelayExhaustsRpcBudgetBeforeDelivery() throws Exception {
        var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress(0),0);
        var received = new java.util.concurrent.CountDownLatch(1);
        server.createContext("/vote", x -> {
            received.countDown();
            x.close();
        });
        server.start();
        var endpoint = URI.create("http://127.0.0.1:"+server.getAddress().getPort());
        try (var transport = new HttpTransport("a",Map.of("b",endpoint),100)) {
            transport.faults(new HttpTransport.Faults(Set.of(),150,0));
            transport.requestVote("b",new RequestVote(1,"a",0,0), ignored -> {});
            assertFalse(received.await(500,TimeUnit.MILLISECONDS));
            transport.faults(new HttpTransport.Faults(Set.of(),0,0));
            transport.requestVote("b",new RequestVote(2,"a",0,0), ignored -> {});
            assertTrue(received.await(2,TimeUnit.SECONDS));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void restoresOnlyCommittedPrefixAndIgnoresIncompleteTempFile() throws Exception {
        try (var disk = open()) {
            disk.load();
            disk.save(state);
        }
        Files.writeString(dir.resolve("state.tmp"),"{");
        try (var disk = open(); var transport = new HttpTransport("a",Map.of(),100)) {
            var node = new RaftNode(new RaftConfig("a",members),disk,transport);
            assertEquals(state,disk.load());
            assertEquals(FOLLOWER,node.status().role());
            assertEquals("b",node.status().votedFor());
            assertEquals(2,node.status().currentTerm());
            assertEquals(1,node.status().lastApplied());
            assertEquals("Москва",node.localState().get("город"));
        }
    }

    @Test
    void corruptOrMissingFileIsNeverReset() throws Exception {
        try (var disk = open()) {
            disk.load();
            Path file = dir.resolve("state.bin");
            Files.writeString(file,"corrupt");
            assertThrows(UncheckedIOException.class,disk::load);
            assertEquals("corrupt",Files.readString(file));
            Files.delete(file);
            assertThrows(IllegalStateException.class,disk::load);
        }
    }

    @Test
    void rejectsWrongMembershipOrInvalidLog() throws Exception {
        try (var disk = open()) {
            disk.load();
        }
        try (var disk = new FileRaftStateStorage(dir,"b",members)) {
            assertThrows(UncheckedIOException.class,disk::load);
        }
        assertThrows(IllegalArgumentException.class,()->new State(1,null,List.of(first),2));
        assertThrows(IllegalArgumentException.class,()->new State(1,null,List.of(first,first),0));
    }

    @Test
    void failedAppendDisablesVotingAndAllFurtherReplication() throws Exception {
        try (var disk = open(); var transport = new HttpTransport("a",Map.of(),100)) {
            var node = new RaftNode(new RaftConfig("a",members),disk,transport);
            node.onRequestVote(new RequestVote(1,"b",0,0));
            var req = new AppendEntries(1,"b",0,0,List.of(first),1);
            Files.createDirectory(dir.resolve("state.tmp"));
            assertThrows(UncheckedIOException.class,()->node.onAppendEntries(req));
            assertTrue(node.status().failed());
            assertTrue(disk.load().log().isEmpty());
            assertThrows(IllegalStateException.class,node::tick);
            assertThrows(IllegalStateException.class,()->node.onAppendEntries(req));
            assertThrows(IllegalStateException.class,()->node.onRequestVote(new RequestVote(2,"b",0,0)));
        }
    }

    @Test
    void commandAndRpcRoundTrip() throws Exception {
        var rpc = new AppendEntries(2,"a",0,0,List.of(first,state.log().getLast(),
                new Entry(3,2,new Command.NoOp())),2);
        for (var item : List.of(rpc,new RequestVote(2,"a",3,2),new RequestVote.Response(2,true),
                new AppendEntries.Response(2,false))) {
            assertEquals(item,MAPPER.readValue(MAPPER.writeValueAsBytes(item),item.getClass()));
        }
    }

    @Test
    void httpRejectsInvalidInputAndReadsUnicodeThroughBarrier() throws Exception {
        var time = new AtomicLong();
        try (var disk = new FileRaftStateStorage(dir,"a",Set.of("a"));
             var transport = new HttpTransport("a",Map.of(),100);
             var client = HttpClient.newHttpClient()) {
            var node = new RaftNode(new RaftConfig("a",Set.of("a")),disk,transport,time::get,()->300);
            try (var api = new NodeServer(node,transport,0,0,1000,false)) {
                String root = "http://127.0.0.1:"+api.port();
                var uri = URI.create(root+"/kv/%D1%8F%2F%20+");
                var builder = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(3));
                var handler = HttpResponse.BodyHandlers.ofString();
                assertEquals(409,client.send(builder.GET().build(),handler).statusCode());
                time.set(300000000L);
                node.tick();
                for (String invalid : List.of("null","{","{}","{\"value\":42}","{\"value\":null}")) {
                    var put = builder.PUT(HttpRequest.BodyPublishers.ofString(invalid)).build();
                    assertEquals(400,client.send(put,handler).statusCode());
                }
                var put = builder.PUT(HttpRequest.BodyPublishers.ofString("{\"value\":\"мир\"}")).build();
                assertEquals(200,client.send(put,handler).statusCode());
                var get = client.send(builder.GET().build(),handler);
                assertEquals("мир",MAPPER.readTree(get.body()).get("value").asText());
                assertEquals("мир",node.localState().get("я/ +"));
                assertEquals(3,node.status().lastApplied());
                assertEquals(200,client.send(builder.DELETE().build(),handler).statusCode());
                assertEquals(404,client.send(builder.GET().build(),handler).statusCode());
                assertEquals(405,client.send(builder.uri(URI.create(root+"/debug/log")).DELETE().build(),handler).statusCode());
            }
        }
    }

    @Test
    void killWriterDuringRepeatedAtomicReplacement() throws Exception {
        try (var disk = open()) {
            disk.load();
            disk.save(state);
        }
        String classpath = Stream.of(StorageHttpTest.class,FileRaftStateStorage.class,ObjectMapper.class,
                        JsonFactory.class,JsonTypeInfo.class,Test.class)
                .map(c->new File(c.getProtectionDomain().getCodeSource().getLocation().getPath()).toString())
                .collect(Collectors.joining(File.pathSeparator));
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-cp",classpath,Writer.class.getName(),dir.toString()).inheritIO().start();
        try {
            long deadline = System.nanoTime()+TimeUnit.SECONDS.toNanos(10);
            while (!Files.exists(dir.resolve("state.tmp")) && process.isAlive() && System.nanoTime()<deadline) {
                Thread.onSpinWait();
            }
            assertTrue(process.isAlive());
            assertTrue(System.nanoTime()<deadline);
        } finally {
            process.destroyForcibly();
            assertTrue(process.waitFor(5,TimeUnit.SECONDS));
        }
        try (var disk = open()) {
            var recovered = disk.load();
            assertEquals(state.log(),recovered.log());
            assertEquals(1,recovered.commitIndex());
            assertTrue(recovered.currentTerm()>=2);
        }
    }

    public static class Writer {
        public static void main(String[] args) throws Exception {
            try (var disk = new FileRaftStateStorage(Path.of(args[0]),"a",Set.of("a","b"))) {
                var initial = disk.load();
                for (long i=3; ; i++) disk.save(initial.vote(i,null));
            }
        }
    }
}
