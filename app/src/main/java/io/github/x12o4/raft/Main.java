package io.github.x12o4.raft;

import io.github.x12o4.raft.core.DeduplicatingStateMachine;
import io.github.x12o4.raft.kv.KeyValueStore;
import io.github.x12o4.raft.net.RaftClient;
import io.github.x12o4.raft.net.RaftServer;
import io.github.x12o4.raft.storage.FileStorage;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

public final class Main {
    public static void main(String[] args) {
        if (args.length == 0) {
            usage();
            System.exit(2);
            return;
        }

        List<String> commandArgs = List.of(args).subList(1, args.length);
        try {
            switch (args[0]) {
                case "server" -> runServer(commandArgs);
                case "client" -> runClient(commandArgs);
                default -> throw new IllegalArgumentException("unknown command: " + args[0]);
            }
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            System.exit(2);
        } catch (IOException e) {
            System.err.println("error: " + e.getMessage());
            System.exit(1);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("error: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void usage() {
        System.err.println(
                "usage: java -jar raft.jar server --id ID --listen PORT --peers ID=HOST:PORT,... --data DIR [--tick-ms MS]");
        System.err.println("       java -jar raft.jar client --nodes ID=HOST:PORT,... COMMAND...");
    }

    private static Map<String, String> parseOptions(List<String> args) {
        // "--id node-0 --listen 7000" -> {"id": "node-0", "listen": "7000"}
        Map<String, String> options = new java.util.LinkedHashMap<>();
        for (int i = 0; i < args.size(); i += 2) {
            String key = args.get(i);
            if (!key.startsWith("--") || key.length() == 2) {
                throw new IllegalArgumentException("option must start with '--': " + key);
            }
            if (i + 1 >= args.size()) {
                throw new IllegalArgumentException("option missing value: " + key);
            }
            String value = args.get(i + 1);
            String name = key.substring(2);
            if (options.putIfAbsent(name, value) != null) {
                throw new IllegalArgumentException("duplicate option: " + key);
            }
        }
        return options;
    }

    private static void runServer(List<String> args) throws IOException, InterruptedException {
        Map<String, String> options = parseOptions(args);
        Set<String> validOptions = Set.of("id", "listen", "peers", "data", "tick-ms");
        for (String option : options.keySet()) {
            if (!validOptions.contains(option)) {
                throw new IllegalArgumentException("unknown option: --" + option);
            }
        }

        String id = requiredOption(options, "id");
        String listenText = requiredOption(options, "listen");
        String peerText = requiredOption(options, "peers");
        Path data = Path.of(requiredOption(options, "data"));
        int port = parsePort(listenText);
        long tickMillis = parseTickMillis(options.getOrDefault("tick-ms", "10"));
        Map<String, InetSocketAddress> peers = Addresses.parse(peerText);
        Files.createDirectories(data);

        RaftServer server = new RaftServer(
                id,
                port,
                peers,
                new FileStorage(data.resolve("state")),
                new DeduplicatingStateMachine(new KeyValueStore()),
                tickMillis);
        server.start();

        CountDownLatch stop = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.close();
            stop.countDown();
        }, "raft-shutdown"));
        stop.await();
    }

    private static String requiredOption(Map<String, String> options, String name) {
        String value = options.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("missing required option: --" + name);
        }
        return value;
    }

    private static int parsePort(String value) {
        int port;
        try {
            port = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--listen must be a number: " + value, e);
        }
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("listen port out of range: " + port);
        }
        return port;
    }

    private static long parseTickMillis(String value) {
        long tickMillis;
        try {
            tickMillis = Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid tick interval: " + value, e);
        }
        if (tickMillis <= 0) {
            throw new IllegalArgumentException("tick interval must be positive: " + tickMillis);
        }
        return tickMillis;
    }

    private static void runClient(List<String> args) throws IOException {
        if (args.size() < 2 || !args.get(0).equals("--nodes")) {
            throw new IllegalArgumentException("client requires --nodes ID=HOST:PORT,...");
        }
        if (args.size() < 3) {
            throw new IllegalArgumentException("client requires a command");
        }

        Map<String, InetSocketAddress> nodes = Addresses.parse(args.get(1));
        List<String> words = new ArrayList<>(args.subList(2, args.size()));
        words.set(0, words.get(0).toUpperCase(Locale.ROOT));
        String payload = String.join(" ", words);
        String result = new RaftClient(nodes).execute(payload);
        System.out.println(result);
        if (result.startsWith("ERR")) {
            System.exit(1);
        }
    }
}
