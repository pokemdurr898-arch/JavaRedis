package com.javaredis.server;

import com.javaredis.persistence.Aof;
import com.javaredis.protocol.Resp;
import com.javaredis.pubsub.PubSub;
import com.javaredis.storage.Store;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** TCP server with a virtual-thread worker per client. */
public final class RedisServer implements AutoCloseable {
    private final int port;
    private final Store store = new Store();
    private final PubSub pubsub = new PubSub();
    private final Aof aof;
    private final CommandProcessor processor;
    private final ExecutorService clients = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean running = new AtomicBoolean();
    private final Set<Socket> activeClients = ConcurrentHashMap.newKeySet();
    private ServerSocket serverSocket;

    public RedisServer(int port, Path aofPath) throws IOException {
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("Port must be between 1 and 65535");
        }
        this.port = port;
        aof = new Aof(aofPath);
        processor = new CommandProcessor(store, aof, pubsub);
        aof.replay(command -> processor.execute(
                command,
                new ByteArrayOutputStream(),
                new PubSub.Subscriber(OutputStream.nullOutputStream()),
                false));
    }

    public void start() throws IOException {
        if (!running.compareAndSet(false, true)) {
            throw new IllegalStateException("Server is already running");
        }

        serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new InetSocketAddress("127.0.0.1", port));

        System.out.println("================================");
        System.out.println("          JavaRedis 1.0");
        System.out.println("================================");
        System.out.println("Listening on 127.0.0.1:" + port);
        System.out.println("Append-only file: enabled");

        while (running.get()) {
            try {
                Socket socket = serverSocket.accept();
                socket.setTcpNoDelay(true);
                activeClients.add(socket);
                clients.submit(() -> handle(socket));
            } catch (SocketException exception) {
                if (running.get()) System.err.println("Accept failed: " + exception.getMessage());
            }
        }
    }

    private void handle(Socket socket) {
        PubSub.Subscriber subscriber = null;
        try (socket) {
            socket.setKeepAlive(true);
            InputStream input = new BufferedInputStream(socket.getInputStream());
            OutputStream output = new BufferedOutputStream(socket.getOutputStream());
            subscriber = new PubSub.Subscriber(output);

            while (running.get() && !socket.isClosed()) {
                List<byte[]> rawArguments;
                try {
                    rawArguments = Resp.readCommand(input);
                } catch (EOFException truncatedCommand) {
                    break;
                }
                if (rawArguments == null) break;

                List<String> arguments = new ArrayList<>(rawArguments.size());
                for (byte[] argument : rawArguments) arguments.add(Resp.text(argument));

                boolean quit = !arguments.isEmpty() && arguments.getFirst().equalsIgnoreCase("QUIT");
                processor.execute(arguments, output, subscriber, true);
                if (quit) break;
            }
        } catch (IOException exception) {
            if (running.get()) System.err.println("Client I/O error: " + exception.getMessage());
        } finally {
            activeClients.remove(socket);
            if (subscriber != null) pubsub.unsubscribe(subscriber, null);
        }
    }

    @Override
    public void close() throws IOException {
        running.set(false);
        if (serverSocket != null) serverSocket.close();
        for (Socket socket : activeClients) {
            try { socket.close(); } catch (IOException ignored) { }
        }
        clients.shutdown();
        try {
            if (!clients.awaitTermination(5, TimeUnit.SECONDS)) clients.shutdownNow();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            clients.shutdownNow();
        }
        aof.close();
    }
}
