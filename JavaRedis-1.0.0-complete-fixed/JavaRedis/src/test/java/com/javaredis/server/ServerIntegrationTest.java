package com.javaredis.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import static org.junit.jupiter.api.Assertions.*;

class ServerIntegrationTest {
    @TempDir Path temp;

    @Test void servesRespCommandsAndRecoversAofAfterRestart() throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0)) { port = probe.getLocalPort(); }
        Path aof = temp.resolve("appendonly.aof");
        RedisServer first = new RedisServer(port, aof);
        Thread serverThread = Thread.ofVirtual().start(() -> { try { first.start(); } catch (IOException ignored) { } });
        try {
            waitForServer(port);
            try (Socket socket = new Socket("127.0.0.1", port)) {
                assertReply(socket, new String[]{"PING"}, "+PONG\r\n");
                assertReply(socket, new String[]{"SET", "portfolio", "JavaRedis"}, "+OK\r\n");
                assertReply(socket, new String[]{"GET", "portfolio"}, "$9\r\nJavaRedis\r\n");
                assertReply(socket, new String[]{"INCR", "counter"}, ":1\r\n");
            }
        } finally { first.close(); serverThread.join(2000); }

        RedisServer second = new RedisServer(port, aof);
        Thread restarted = Thread.ofVirtual().start(() -> { try { second.start(); } catch (IOException ignored) { } });
        try {
            waitForServer(port);
            try (Socket socket = new Socket("127.0.0.1", port)) {
                assertReply(socket, new String[]{"GET", "portfolio"}, "$9\r\nJavaRedis\r\n");
                assertReply(socket, new String[]{"GET", "counter"}, "$1\r\n1\r\n");
            }
        } finally { second.close(); restarted.join(2000); }
    }

    private static void waitForServer(int port) throws InterruptedException {
        for (int i = 0; i < 50; i++) {
            try (Socket ignored = new Socket("127.0.0.1", port)) { return; }
            catch (IOException e) { Thread.sleep(20); }
        }
        fail("Server did not start on port " + port);
    }

    private static void assertReply(Socket socket, String[] args, String expected) throws IOException {
        OutputStream out = socket.getOutputStream();
        out.write(("*" + args.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
        for (String arg : args) {
            byte[] value = arg.getBytes(StandardCharsets.UTF_8);
            out.write(("$" + value.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
            out.write(value); out.write("\r\n".getBytes(StandardCharsets.US_ASCII));
        }
        out.flush();
        byte[] actual = socket.getInputStream().readNBytes(expected.getBytes(StandardCharsets.UTF_8).length);
        assertEquals(expected, new String(actual, StandardCharsets.UTF_8));
    }
}
