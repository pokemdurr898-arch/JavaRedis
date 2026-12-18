package com.javaredis.server;

import com.javaredis.persistence.Aof;
import com.javaredis.protocol.Resp;
import com.javaredis.pubsub.PubSub;
import com.javaredis.storage.Store;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/** Executes the supported Redis command subset and emits RESP2 replies. */
public final class CommandProcessor {
    private final Store store;
    private final Aof aof;
    private final PubSub pubsub;

    public CommandProcessor(Store store, Aof aof, PubSub pubsub) {
        this.store = store;
        this.aof = aof;
        this.pubsub = pubsub;
    }

    /** Serializes command execution to preserve command order and AOF replay consistency. */
    public synchronized void execute(
            List<String> args,
            OutputStream out,
            PubSub.Subscriber subscriber,
            boolean persist) throws IOException {
        if (args.isEmpty()) {
            Resp.error(out, "ERR empty command");
            return;
        }

        String command = args.getFirst().toUpperCase(Locale.ROOT);
        try {
            switch (command) {
                case "PING" -> {
                    arity(args, 1, 2);
                    if (args.size() == 1) Resp.simple(out, "PONG");
                    else Resp.bulk(out, args.get(1));
                }
                case "ECHO" -> {
                    arity(args, 2, 2);
                    Resp.bulk(out, args.get(1));
                }
                case "QUIT" -> {
                    arity(args, 1, 1);
                    Resp.simple(out, "OK");
                }
                case "SET" -> {
                    arity(args, 3, 3);
                    log(persist, args);
                    store.set(args.get(1), args.get(2));
                    Resp.simple(out, "OK");
                }
                case "GET" -> {
                    arity(args, 2, 2);
                    Resp.bulk(out, store.get(args.get(1)));
                }
                case "DEL" -> {
                    arity(args, 2, Integer.MAX_VALUE);
                    log(persist, args);
                    Resp.integer(out, store.del(args.subList(1, args.size()).toArray(String[]::new)));
                }
                case "EXISTS" -> {
                    arity(args, 2, Integer.MAX_VALUE);
                    long count = 0;
                    for (int i = 1; i < args.size(); i++) if (store.exists(args.get(i))) count++;
                    Resp.integer(out, count);
                }
                case "TYPE" -> {
                    arity(args, 2, 2);
                    Resp.simple(out, store.type(args.get(1)));
                }
                case "INCR" -> {
                    arity(args, 2, 2);
                    log(persist, args);
                    Resp.integer(out, store.incrBy(args.get(1), 1));
                }
                case "DECR" -> {
                    arity(args, 2, 2);
                    log(persist, args);
                    Resp.integer(out, store.incrBy(args.get(1), -1));
                }
                case "INCRBY" -> {
                    arity(args, 3, 3);
                    long amount = parseLong(args.get(2));
                    log(persist, args);
                    Resp.integer(out, store.incrBy(args.get(1), amount));
                }
                case "DECRBY" -> {
                    arity(args, 3, 3);
                    long amount = parseLong(args.get(2));
                    final long delta;
                    try {
                        delta = Math.negateExact(amount);
                    } catch (ArithmeticException exception) {
                        throw new IllegalArgumentException("ERR increment or decrement would overflow");
                    }
                    log(persist, args);
                    Resp.integer(out, store.incrBy(args.get(1), delta));
                }
                case "EXPIRE" -> {
                    arity(args, 3, 3);
                    long seconds = parseLong(args.get(2));
                    long deadline = safeAdd(System.currentTimeMillis(), safeMultiply(seconds, 1000));
                    boolean exists = store.exists(args.get(1));
                    if (exists && persist) {
                        log(true, List.of("PEXPIREAT", args.get(1), Long.toString(deadline)));
                    }
                    Resp.integer(out, store.expireAt(args.get(1), deadline) ? 1 : 0);
                }
                case "PEXPIREAT" -> {
                    arity(args, 3, 3);
                    Resp.integer(out, store.expireAt(args.get(1), parseLong(args.get(2))) ? 1 : 0);
                }
                case "TTL" -> {
                    arity(args, 2, 2);
                    Resp.integer(out, store.ttl(args.get(1)));
                }
                case "PERSIST" -> {
                    arity(args, 2, 2);
                    boolean hasExpiration = store.ttl(args.get(1)) >= 0;
                    if (hasExpiration && persist) log(true, List.of("PERSIST", args.get(1)));
                    Resp.integer(out, store.persist(args.get(1)) ? 1 : 0);
                }
                case "LPUSH", "RPUSH" -> {
                    arity(args, 3, Integer.MAX_VALUE);
                    log(persist, args);
                    String[] values = args.subList(2, args.size()).toArray(String[]::new);
                    Resp.integer(out, store.push(args.get(1), command.equals("LPUSH"), values));
                }
                case "LPOP", "RPOP" -> {
                    arity(args, 2, 2);
                    log(persist, args);
                    Resp.bulk(out, store.pop(args.get(1), command.equals("LPOP")));
                }
                case "LRANGE" -> {
                    arity(args, 4, 4);
                    Resp.array(out, store.range(args.get(1), parseLong(args.get(2)), parseLong(args.get(3))));
                }
                case "LLEN" -> {
                    arity(args, 2, 2);
                    Resp.integer(out, store.llen(args.get(1)));
                }
                case "HSET" -> {
                    arity(args, 4, Integer.MAX_VALUE);
                    if ((args.size() - 2) % 2 != 0) {
                        throw new IllegalArgumentException("ERR wrong number of arguments for 'hset' command");
                    }
                    log(persist, args);
                    long added = 0;
                    for (int i = 2; i < args.size(); i += 2) {
                        added += store.hset(args.get(1), args.get(i), args.get(i + 1));
                    }
                    Resp.integer(out, added);
                }
                case "HGET" -> {
                    arity(args, 3, 3);
                    Resp.bulk(out, store.hget(args.get(1), args.get(2)));
                }
                case "HDEL" -> {
                    arity(args, 3, Integer.MAX_VALUE);
                    log(persist, args);
                    Resp.integer(out, store.hdel(args.get(1), args.subList(2, args.size()).toArray(String[]::new)));
                }
                case "HEXISTS" -> {
                    arity(args, 3, 3);
                    Resp.integer(out, store.hexists(args.get(1), args.get(2)));
                }
                case "HLEN" -> {
                    arity(args, 2, 2);
                    Resp.integer(out, store.hlen(args.get(1)));
                }
                case "HGETALL" -> {
                    arity(args, 2, 2);
                    Resp.array(out, store.hgetall(args.get(1)));
                }
                case "HKEYS" -> {
                    arity(args, 2, 2);
                    Resp.array(out, store.hkeys(args.get(1)));
                }
                case "HVALS" -> {
                    arity(args, 2, 2);
                    Resp.array(out, store.hvals(args.get(1)));
                }
                case "PUBLISH" -> {
                    arity(args, 3, 3);
                    Resp.integer(out, pubsub.publish(args.get(1), args.get(2)));
                }
                case "SUBSCRIBE" -> {
                    arity(args, 2, Integer.MAX_VALUE);
                    synchronized (subscriber) {
                        for (int i = 1; i < args.size(); i++) {
                            String channel = args.get(i);
                            int count = pubsub.subscribe(subscriber, channel);
                            Resp.array(out, List.of("subscribe", channel, Integer.toString(count)));
                        }
                        out.flush();
                    }
                }
                case "UNSUBSCRIBE" -> {
                    arity(args, 1, Integer.MAX_VALUE);
                    synchronized (subscriber) {
                        if (args.size() == 1) {
                            for (String channel : new ArrayList<>(subscriber.channels)) {
                                int count = pubsub.unsubscribe(subscriber, channel);
                                Resp.array(out, List.of("unsubscribe", channel, Integer.toString(count)));
                            }
                            if (subscriber.channels.isEmpty()) {
                                Resp.array(out, Arrays.asList("unsubscribe", null, "0"));
                            }
                        } else {
                            for (int i = 1; i < args.size(); i++) {
                                String channel = args.get(i);
                                int count = pubsub.unsubscribe(subscriber, channel);
                                Resp.array(out, Arrays.asList("unsubscribe", channel, Integer.toString(count)));
                            }
                        }
                        out.flush();
                    }
                }
                case "PUBSUB" -> {
                    arity(args, 2, Integer.MAX_VALUE);
                    if (!args.get(1).equalsIgnoreCase("NUMSUB")) {
                        throw new IllegalArgumentException("ERR unsupported PUBSUB subcommand");
                    }
                    List<String> result = new ArrayList<>();
                    for (int i = 2; i < args.size(); i++) {
                        result.add(args.get(i));
                        result.add(Integer.toString(pubsub.countChannel(args.get(i))));
                    }
                    Resp.array(out, result);
                }
                case "DBSIZE" -> {
                    arity(args, 1, 1);
                    Resp.integer(out, store.dbSize());
                }
                case "FLUSHDB" -> {
                    arity(args, 1, 1);
                    log(persist, args);
                    store.clear();
                    Resp.simple(out, "OK");
                }
                case "CLIENT" -> {
                    if (args.size() >= 2 && args.get(1).equalsIgnoreCase("SETINFO")) {
                        Resp.simple(out, "OK");
                    } else if (args.size() == 2 && args.get(1).equalsIgnoreCase("ID")) {
                        Resp.integer(out, subscriber.id);
                    } else {
                        Resp.error(out, "ERR unsupported CLIENT subcommand");
                    }
                }
                case "SELECT" -> {
                    arity(args, 2, 2);
                    if (!args.get(1).equals("0")) Resp.error(out, "ERR DB index is out of range");
                    else Resp.simple(out, "OK");
                }
                case "HELLO" -> {
                    arity(args, 2, 2);
                    if (!args.get(1).equals("2")) {
                        Resp.error(out, "ERR this server supports RESP2 only");
                    } else {
                        Resp.array(out, List.of(
                                "server", "javaredis", "version", "1.0.0", "proto", "2",
                                "id", Long.toString(subscriber.id), "mode", "standalone", "role", "master"));
                    }
                }
                case "COMMAND" -> Resp.error(out, "ERR COMMAND introspection is not supported");
                default -> Resp.error(out, "ERR unknown command '" + command.toLowerCase(Locale.ROOT) + "'");
            }
            out.flush();
        } catch (IllegalArgumentException exception) {
            Resp.error(out, exception.getMessage());
            out.flush();
        }
    }

    private void log(boolean persist, List<String> args) throws IOException {
        if (persist && aof != null) aof.append(args);
    }

    private static void arity(List<String> args, int minimum, int maximum) {
        if (args.size() < minimum || args.size() > maximum) {
            throw new IllegalArgumentException(
                    "ERR wrong number of arguments for '" + args.getFirst().toLowerCase(Locale.ROOT) + "' command");
        }
    }

    private static long parseLong(String value) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("ERR value is not an integer or out of range");
        }
    }

    private static long safeAdd(long left, long right) {
        try {
            return Math.addExact(left, right);
        } catch (ArithmeticException exception) {
            return right < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
    }

    private static long safeMultiply(long left, long right) {
        try {
            return Math.multiplyExact(left, right);
        } catch (ArithmeticException exception) {
            return left < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
    }
}
