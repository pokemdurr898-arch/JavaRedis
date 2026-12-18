package com.javaredis.persistence;

import com.javaredis.protocol.Resp;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/** Append-only file containing RESP-encoded commands. */
public final class Aof implements Closeable {
    private final Path path;
    private final OutputStream output;

    public Aof(Path path) throws IOException {
        this.path = path;
        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) Files.createDirectories(parent);
        output = new BufferedOutputStream(Files.newOutputStream(
                path, StandardOpenOption.CREATE, StandardOpenOption.APPEND));
    }

    public synchronized void append(List<String> command) throws IOException {
        Resp.writeCommand(output, command);
        output.flush();
    }

    /** Replays complete commands and truncates an incomplete final command after a crash. */
    public void replay(ReplayConsumer consumer) throws IOException {
        if (!Files.exists(path)) return;

        try (CountingInputStream input = new CountingInputStream(Files.newInputStream(path))) {
            while (true) {
                long commandStart = input.count;
                List<byte[]> raw;
                try {
                    raw = Resp.readCommand(input);
                } catch (EOFException truncatedCommand) {
                    truncate(commandStart);
                    break;
                }
                if (raw == null) break;

                List<String> command = new ArrayList<>(raw.size());
                for (byte[] argument : raw) command.add(Resp.text(argument));
                if (!command.isEmpty()) consumer.accept(command);
            }
        }
    }

    private void truncate(long length) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
            channel.truncate(length);
        }
    }

    @FunctionalInterface
    public interface ReplayConsumer {
        void accept(List<String> command) throws IOException;
    }

    @Override
    public synchronized void close() throws IOException {
        output.close();
    }

    private static final class CountingInputStream extends FilterInputStream {
        private long count;

        private CountingInputStream(InputStream input) {
            super(input);
        }

        @Override
        public int read() throws IOException {
            int value = super.read();
            if (value != -1) count++;
            return value;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            int bytesRead = super.read(buffer, offset, length);
            if (bytesRead > 0) count += bytesRead;
            return bytesRead;
        }
    }
}
