package com.javaredis;

import com.javaredis.server.RedisServer;
import java.nio.file.Path;

/** Application entry point. */
public final class Main {
    private Main() { }

    public static void main(String[] args) {
        int port = 6380;
        Path aofPath = Path.of("data", "appendonly.aof");

        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--port") && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            } else if (args[i].equals("--aof") && i + 1 < args.length) {
                aofPath = Path.of(args[++i]);
            } else if (args[i].equals("--help")) {
                System.out.println("Usage: java -jar javaredis-1.0.0.jar [--port PORT] [--aof FILE]");
                return;
            } else {
                System.err.println("Unknown or incomplete argument: " + args[i]);
                System.exit(2);
            }
        }

        try (RedisServer server = new RedisServer(port, aofPath)) {
            server.start();
        } catch (Exception exception) {
            System.err.println("JavaRedis failed: " + exception.getMessage());
            System.exit(1);
        }
    }
}
