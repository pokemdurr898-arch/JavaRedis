package com.javaredis.protocol;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** RESP2 command reader and response writer. Values are byte-safe at the protocol boundary. */
public final class Resp {
    private static final int MAX_BULK = 64 * 1024 * 1024;
    private static final int MAX_ARRAY = 1_000_000;
    private Resp() {}

    public static List<byte[]> readCommand(InputStream in) throws IOException {
        int first = in.read();
        if (first == -1) return null;
        if (first == '*') {
            int count = readNumberLine(in);
            if (count < 0 || count > MAX_ARRAY) throw new IOException("Invalid RESP array length");
            List<byte[]> args = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int marker = in.read();
                if (marker != '$') throw new IOException("Expected RESP bulk string");
                int length = readNumberLine(in);
                if (length < 0 || length > MAX_BULK) throw new IOException("Invalid RESP bulk length");
                byte[] value = in.readNBytes(length);
                if (value.length != length) throw new EOFException("Truncated RESP bulk string");
                expectCrlf(in);
                args.add(value);
            }
            return args;
        }
        // Redis inline protocol support (useful for simple telnet/netcat testing).
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        line.write(first);
        while (true) {
            int b = in.read();
            if (b == -1) throw new EOFException("Truncated inline command");
            if (b == '\r') { if (in.read() != '\n') throw new IOException("Expected CRLF"); break; }
            line.write(b);
            if (line.size() > 1024 * 1024) throw new IOException("Inline command too large");
        }
        String[] parts = line.toString(StandardCharsets.ISO_8859_1).trim().split("\\s+");
        List<byte[]> args = new ArrayList<>();
        for (String part : parts) if (!part.isEmpty()) args.add(part.getBytes(StandardCharsets.ISO_8859_1));
        return args;
    }

    private static int readNumberLine(InputStream in) throws IOException {
        String line = readLine(in);
        try { return Integer.parseInt(line); }
        catch (NumberFormatException e) { throw new IOException("Invalid RESP integer", e); }
    }
    private static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        while (true) {
            int b = in.read();
            if (b == -1) throw new EOFException("Truncated RESP line");
            if (b == '\r') { if (in.read() != '\n') throw new IOException("Expected CRLF"); return out.toString(StandardCharsets.US_ASCII); }
            out.write(b);
            if (out.size() > 1024) throw new IOException("RESP line too long");
        }
    }
    private static void expectCrlf(InputStream in) throws IOException {
        if (in.read() != '\r' || in.read() != '\n') throw new IOException("Expected CRLF after bulk string");
    }

    public static void simple(OutputStream out, String value) throws IOException { write(out, "+" + value + "\r\n"); }
    public static void error(OutputStream out, String value) throws IOException { write(out, "-" + value + "\r\n"); }
    public static void integer(OutputStream out, long value) throws IOException { write(out, ":" + value + "\r\n"); }
    public static void bulk(OutputStream out, String value) throws IOException {
        if (value == null) { write(out, "$-1\r\n"); return; }
        byte[] bytes = value.getBytes(StandardCharsets.ISO_8859_1);
        write(out, "$" + bytes.length + "\r\n"); out.write(bytes); write(out, "\r\n");
    }
    public static void array(OutputStream out, List<String> values) throws IOException {
        write(out, "*" + values.size() + "\r\n"); for (String value : values) bulk(out, value);
    }
    public static void nullArray(OutputStream out) throws IOException { write(out, "*-1\r\n"); }
    public static void writeCommand(OutputStream out, List<String> args) throws IOException {
        write(out, "*" + args.size() + "\r\n");
        for (String arg : args) { byte[] b = arg.getBytes(StandardCharsets.ISO_8859_1); write(out, "$" + b.length + "\r\n"); out.write(b); write(out, "\r\n"); }
    }
    private static void write(OutputStream out, String value) throws IOException { out.write(value.getBytes(StandardCharsets.ISO_8859_1)); }
    public static String text(byte[] value) { return new String(value, StandardCharsets.ISO_8859_1); }
}
