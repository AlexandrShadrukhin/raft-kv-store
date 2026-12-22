package ru.shadrukhin.raft.http;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import ru.shadrukhin.raft.core.RaftNode;
import ru.shadrukhin.raft.kv.Command;
import ru.shadrukhin.raft.rpc.AppendEntries;
import ru.shadrukhin.raft.rpc.RequestVote;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.Map;
import java.util.concurrent.*;

import static java.nio.charset.StandardCharsets.UTF_8;
import static ru.shadrukhin.raft.Json.MAPPER;

public final class NodeServer implements AutoCloseable {
    private final RaftNode node;
    private final HttpTransport transport;
    private final long timeout;
    private final boolean enableFaults;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore clients = new Semaphore(64);
    private final HttpServer api;
    private final HttpServer rpc;

    public NodeServer(RaftNode node, HttpTransport transport, int port, int rpcPort,
                      long timeout, boolean enableFaults) throws IOException {
        this.node = node;
        this.transport = transport;
        this.timeout = timeout;
        this.enableFaults = enableFaults;
        api = server(port, false);
        rpc = server(rpcPort, true);
    }

    private HttpServer server(int port, boolean internal) throws IOException {
        var server = HttpServer.create(new InetSocketAddress(port), 64);
        server.setExecutor(workers);
        server.createContext("/", exchange -> handle(exchange, internal));
        server.start();
        return server;
    }

    public int port() {
        return api.getAddress().getPort();
    }

    private record Error(String error, String leaderId) {}
    private record Result(int code, Object body) {}

    private void handle(HttpExchange exchange, boolean internal) throws IOException {
        try (exchange) {
            var headers = exchange.getResponseHeaders();
            headers.set("Cache-Control", "no-store");
            headers.set("Content-Type", "application/json; charset=utf-8");
            if (!internal && !exchange.getRequestURI().getPath().equals("/faults")) {
                String origin = exchange.getRequestHeaders().getFirst("Origin");
                if ("http://localhost:8080".equals(origin) || "http://127.0.0.1:8080".equals(origin)) {
                    headers.set("Access-Control-Allow-Origin", origin);
                    headers.set("Access-Control-Allow-Headers", "Content-Type");
                    headers.set("Access-Control-Allow-Methods", "GET,PUT,DELETE,OPTIONS");
                }
            }
            Result result;
            try {
                result = route(exchange, internal);
            } catch (RaftNode.NotLeader e) {
                result = error(409, "not_leader");
            } catch (TimeoutException e) {
                result = error(504, "quorum_timeout_outcome_unknown");
            } catch (IllegalArgumentException | JsonProcessingException e) {
                result = error(400, "invalid_request");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                result = error(503, "stopping");
            } catch (RuntimeException e) {
                result = error(503, "node_unavailable");
            }
            byte[] bytes = MAPPER.writeValueAsBytes(result.body);
            exchange.sendResponseHeaders(result.code, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    private Result error(int code, String message) {
        return new Result(code, new Error(message, node.status().leaderId()));
    }

    private Result route(HttpExchange x, boolean internal) throws IOException, TimeoutException, InterruptedException {
        String path = x.getRequestURI().getRawPath();
        String method = x.getRequestMethod();
        if (node.status().failed()) return error(503, "storage_failed");
        if (internal) {
            if (!method.equals("POST")) return error(405, "post_required");
            if (path.equals("/vote")) {
                var request = parse(x, RequestVote.class, 4096);
                if (!transport.blocked(request.candidateId())) return new Result(200, node.onRequestVote(request));
            } else if (path.equals("/append")) {
                var request = parse(x, AppendEntries.class, 8 * 1024 * 1024);
                if (!transport.blocked(request.leaderId())) return new Result(200, node.onAppendEntries(request));
            }
            return error(503, "blocked_or_unknown");
        }
        if (method.equals("OPTIONS")) return new Result(200, Map.of());
        if (path.equals("/faults") && enableFaults && method.equals("POST")
                && !x.getRequestHeaders().containsKey("Origin")) {
            var policy = parse(x, HttpTransport.Faults.class, 4096);
            transport.faults(policy);
            return new Result(200, policy);
        }
        if (path.startsWith("/kv/")) {
            if (!clients.tryAcquire()) return error(429, "busy");
            try {
                return kv(x, path.substring(4));
            } finally {
                clients.release();
            }
        }
        if (!method.equals("GET")) return error(405, "method_not_allowed");
        return switch (path) {
            case "/health" -> new Result(200, Map.of("ok", true));
            case "/status" -> new Result(200, node.status());
            case "/debug/state" -> new Result(200, node.localState());
            case "/debug/log" -> new Result(200, node.log());
            default -> error(404, "unknown_path");
        };
    }

    private Result kv(HttpExchange x, String raw) throws IOException, TimeoutException, InterruptedException {
        if (raw.contains("/") || raw.length() > 4096) return error(400, "invalid_key");
        String key = decodeKey(raw);
        Command.validateKey(key);
        switch (x.getRequestMethod()) {
            case "GET" -> {
                var value = node.read(key, timeout);
                if (value.isEmpty()) return error(404, "missing_key");
                return new Result(200, Map.of("key", key, "value", value.get()));
            }
            case "PUT" -> {
                var body = parse(x, com.fasterxml.jackson.databind.JsonNode.class, 32768);
                if (body.size() != 1 || !body.path("value").isTextual()) return error(400, "string_value_required");
                node.write(new Command.Put(key, body.get("value").textValue()), timeout);
            }
            case "DELETE" -> node.write(new Command.Delete(key), timeout);
            default -> { return error(405, "method_not_allowed"); }
        }
        return new Result(200, Map.of("key", key, "applied", true));
    }

    private static String decodeKey(String raw) {
        // Decode exactly one path segment. A literal plus is not a form-encoded space.
        var bytes = ByteBuffer.allocate(raw.length());
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == '%') {
                bytes.put((byte) Integer.parseInt(raw, i + 1, i + 3, 16));
                i += 2;
            } else {
                if (c > 127) throw new IllegalArgumentException("Percent-encode UTF-8");
                bytes.put((byte) c);
            }
        }
        try {
            return UTF_8.newDecoder().decode(bytes.flip()).toString();
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("Invalid UTF-8", e);
        }
    }

    private static <T> T parse(HttpExchange x, Class<T> type, int limit) throws IOException {
        byte[] bytes = x.getRequestBody().readNBytes(limit + 1);
        if (bytes.length > limit) throw new IllegalArgumentException("Oversize request");
        T value = MAPPER.readValue(bytes, type);
        if (value == null) throw new IllegalArgumentException("Null request");
        return value;
    }

    @Override
    public void close() {
        api.stop(0);
        rpc.stop(0);
        workers.shutdownNow();
        workers.close();
    }
}
