package ru.shadrukhin.raft.http;

import ru.shadrukhin.raft.rpc.AppendEntries;
import ru.shadrukhin.raft.rpc.RaftTransport;
import ru.shadrukhin.raft.rpc.RequestVote;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.function.Consumer;

import static ru.shadrukhin.raft.Json.MAPPER;

public final class HttpTransport implements RaftTransport, AutoCloseable {
    public record Faults(Set<String> blocked, int delayMs, double loss) {
        public Faults {
            blocked = Set.copyOf(blocked);
            if (delayMs < 0 || delayMs > 10000 || !(loss >= 0 && loss <= 1)) {
                throw new IllegalArgumentException("Invalid faults");
            }
        }
    }

    private final String id;
    private final Map<String, URI> peers;
    private final Duration timeout;
    private final HttpClient client;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    // Each peer has at most one vote and one replication request in flight.
    private final Set<String> active = ConcurrentHashMap.newKeySet();
    private final Set<String> unreachable = ConcurrentHashMap.newKeySet();
    private volatile Faults faults = new Faults(Set.of(), 0, 0);

    public HttpTransport(String id, Map<String, URI> peers, int timeoutMs) {
        this.id = id;
        this.peers = Map.copyOf(peers);
        timeout = Duration.ofMillis(timeoutMs);
        client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(timeout).build();
    }

    public void faults(Faults faults) {
        this.faults = faults;
    }

    public boolean blocked(String peer) {
        return faults.blocked.contains(peer);
    }

    @Override
    public void requestVote(String peer, RequestVote request, Consumer<RequestVote.Response> reply) {
        send(peer, "/vote", request, RequestVote.Response.class, reply);
    }

    @Override
    public void appendEntries(String peer, AppendEntries request, Consumer<AppendEntries.Response> reply) {
        send(peer, "/append", request, AppendEntries.Response.class, reply);
    }

    private <T> void send(String peer, String path, Object body, Class<T> type, Consumer<T> reply) {
        String slot = peer + path;
        if (workers.isShutdown() || blocked(peer) || !active.add(slot)) return;
        workers.execute(() -> {
            T value;
            try {
                Faults policy = faults;
                if (ThreadLocalRandom.current().nextDouble() < policy.loss) return;
                // Injection consumes the RPC budget, including time spent waiting to send.
                long started = System.nanoTime();
                TimeUnit.MILLISECONDS.sleep(Math.min(policy.delayMs, timeout.toMillis()));
                long remaining = timeout.toNanos() - (System.nanoTime() - started);
                if (remaining <= 0) return;
                if (blocked(peer)) return;
                var request = HttpRequest.newBuilder(peers.get(peer).resolve(path))
                        .timeout(Duration.ofNanos(remaining)).header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(MAPPER.writeValueAsBytes(body))).build();
                var response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
                if (response.statusCode() != 200 || response.body().length > 1024) {
                    throw new IOException("Invalid RPC response " + response.statusCode());
                }
                value = MAPPER.readValue(response.body(), type);
                if (value == null) throw new IOException("Empty RPC response");
                if (unreachable.remove(peer)) System.out.println(java.time.Instant.now() + " " + id + " restored " + peer);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException | RuntimeException e) {
                if (unreachable.add(peer)) {
                    System.err.println(java.time.Instant.now() + " " + id + " unreachable " + peer + " " + e);
                }
                return;
            } finally {
                active.remove(slot);
            }
            if (!blocked(peer)) reply.accept(value);
        });
    }

    @Override
    public void close() {
        workers.shutdownNow();
        client.shutdownNow();
        workers.close();
        client.close();
    }
}
