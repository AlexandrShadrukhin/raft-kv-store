package ru.shadrukhin.raft;

import com.sun.net.httpserver.HttpServer;
import ru.shadrukhin.raft.core.RaftConfig;
import ru.shadrukhin.raft.core.RaftNode;
import ru.shadrukhin.raft.http.HttpTransport;
import ru.shadrukhin.raft.http.NodeServer;
import ru.shadrukhin.raft.storage.FileRaftStateStorage;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class Main {
    private static String env(String key, String fallback) {
        return System.getenv().getOrDefault(key, fallback);
    }

    private static int number(String key, int fallback) {
        int value = Integer.parseInt(env(key, Integer.toString(fallback)));
        if (value <= 0) throw new IllegalArgumentException(key);
        return value;
    }

    public static void main(String[] args) throws Exception {
        int port = number("HTTP_PORT", 8080);
        if (Boolean.parseBoolean(env("DASHBOARD", "false"))) {
            dashboard(port);
            return;
        }
        int rpc = number("RPC_PORT", 9090);
        String id = env("NODE_ID", "node-1");
        var peers = new HashMap<String, URI>();
        for (String member : env("MEMBERS", id + "=http://localhost:" + rpc).split(",")) {
            var pair = member.split("=", 2);
            var uri = URI.create(pair[1]);
            if (!"http".equals(uri.getScheme()) || uri.getHost() == null || peers.put(pair[0], uri) != null) {
                throw new IllegalArgumentException(member);
            }
        }
        var config = new RaftConfig(id, peers.keySet(), number("HEARTBEAT_MS", 100),
                number("ELECTION_MIN_MS", 300), number("ELECTION_MAX_MS", 600));
        var storage = new FileRaftStateStorage(Path.of(env("DATA_DIR", "data/" + id)), id, config.members());
        var transport = new HttpTransport(id, peers, number("RPC_TIMEOUT_MS", 250));
        var node = new RaftNode(config, storage, transport);
        var server = new NodeServer(node, transport, port, rpc, number("CLIENT_TIMEOUT_MS", 1800),
                Boolean.parseBoolean(env("ENABLE_FAULTS", "false")));
        var timer = Executors.newSingleThreadScheduledExecutor();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            timer.shutdownNow();
            timer.close();
            server.close();
            transport.close();
            try {
                storage.close();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }));
        timer.scheduleWithFixedDelay(() -> {
            try {
                node.tick();
            } catch (RuntimeException e) {
                e.printStackTrace();
                Thread.startVirtualThread(() -> System.exit(1));
            }
        }, 0, Math.min(10, config.heartbeatMs()), TimeUnit.MILLISECONDS);
        System.out.println(java.time.Instant.now() + " " + id + " HTTP=" + port + " RPC=" + rpc);
    }

    private static void dashboard(int port) throws Exception {
        var server = HttpServer.create(new InetSocketAddress(port), 32);
        server.createContext("/", x -> {
            try (x) {
                String file = x.getRequestURI().getPath();
                String mime = switch (file) {
                    case "/" -> "text/html";
                    case "/app.js" -> "text/javascript";
                    case "/style.css" -> "text/css";
                    default -> null;
                };
                if (mime == null) {
                    x.sendResponseHeaders(404, -1);
                    return;
                }
                try (var in = Main.class.getResourceAsStream("/web" + (file.equals("/") ? "/index.html" : file))) {
                    var bytes = in.readAllBytes();
                    x.getResponseHeaders().set("Content-Type", mime + "; charset=utf-8");
                    x.sendResponseHeaders(200, bytes.length);
                    x.getResponseBody().write(bytes);
                }
            }
        });
        Runtime.getRuntime().addShutdownHook(new Thread(() -> server.stop(0)));
        server.start();
    }
}
