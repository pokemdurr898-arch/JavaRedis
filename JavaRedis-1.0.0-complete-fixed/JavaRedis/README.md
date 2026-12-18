# JavaRedis

A small Redis-compatible TCP key/value server implemented from scratch in **Java 21**. It speaks the RESP2 wire protocol and is designed to be exercised with the real `redis-cli` and RESP2-compatible client libraries.

> JavaRedis implements a documented Redis command subset. It is not a drop-in replacement for every Redis feature, and it does not implement RESP3, clustering, replication, Lua, transactions, ACLs, or Redis persistence-format compatibility.

## Features

- TCP server on `127.0.0.1:6380` by default.
- RESP2 arrays and bulk-string command parsing, simple strings, errors, integers, bulk strings, and arrays in replies.
- One Java virtual thread per connected client (Java 21). The command dispatcher serializes command execution for deterministic Redis-like ordering and AOF consistency; clients remain independently connected.
- Strings: `SET`, `GET`, `DEL`, `EXISTS`, `TYPE`, `INCR`, `DECR`, `INCRBY`, `DECRBY`.
- Expiration: `EXPIRE`, `TTL`, `PERSIST`.
- Lists: `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`.
- Hashes: `HSET`, `HGET`, `HDEL`, `HEXISTS`, `HLEN`, `HGETALL`, `HKEYS`, `HVALS`.
- Pub/Sub: `PUBLISH`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBSUB NUMSUB`.
- Operational commands: `PING`, `ECHO`, `QUIT`, `DBSIZE`, `FLUSHDB`, `SELECT 0`, and `CLIENT SETINFO` and `CLIENT ID` compatibility. `COMMAND` introspection is explicitly unsupported.
- RESP-encoded append-only file (AOF), flushed on each write command and replayed on startup.
- JUnit 5 unit and socket-level integration tests.

## Requirements

- JDK 21 or newer
- Apache Maven 3.9+
- Optional: Redis CLI (`redis-cli`) for compatibility testing

## Build and run

```bash
mvn clean test
mvn package
java -jar target/javaredis-1.0.0.jar
```

The default AOF path is `data/appendonly.aof`. Override the port or AOF file:

```bash
java -jar target/javaredis-1.0.0.jar --port 6380 --aof data/appendonly.aof
```

For IDE use, run `com.javaredis.Main` directly. A prebuilt executable JAR is also included at `release/javaredis-1.0.0.jar`; run it with `java -jar release/javaredis-1.0.0.jar`.

## Try with redis-cli

In another terminal:

```bash
redis-cli -p 6380
```

Example session:

```text
127.0.0.1:6380> PING
PONG
127.0.0.1:6380> SET language Java
OK
127.0.0.1:6380> GET language
"Java"
127.0.0.1:6380> INCR visits
(integer) 1
127.0.0.1:6380> LPUSH languages Java Python
(integer) 2
127.0.0.1:6380> LRANGE languages 0 -1
1) "Python"
2) "Java"
127.0.0.1:6380> HSET user name Kevin
(integer) 1
127.0.0.1:6380> HGET user name
"Kevin"
```

Persistence check: write a key, stop the server with Ctrl+C, restart it using the same AOF path, then `GET` the key.

## Pub/Sub check

Open two terminals. In terminal A:

```bash
redis-cli -p 6380
SUBSCRIBE announcements
```

In terminal B:

```bash
redis-cli -p 6380
PUBLISH announcements "JavaRedis is running"
```

Terminal A should receive a `message` array.

## Automated tests

```bash
mvn test
```

The tests cover RESP parsing, typed storage behavior, expiration, and socket-level server/AOF restart integration. The server binds to loopback by default intentionally; it is suitable for local development, not an internet-facing deployment.

## Architecture

```text
redis-cli / RESP2 client
        |
        | TCP
        v
RedisServer (virtual-thread client handlers)
        |
        v
RESP parser -> CommandProcessor
                  |       |
                  v       v
                Store   PubSub
                  |
                  v
             AOF persistence
```

## Limitations and engineering notes

- RESP2 is supported; RESP3 is not.
- RESP bulk-string payloads are preserved byte-for-byte using a reversible ISO-8859-1 mapping inside the Java string-based storage layer; command names and numeric arguments remain ASCII-compatible.
- Each storage command is synchronized and atomic. Multi-command transactions and pipelined transaction semantics are not implemented.
- AOF durability uses flushes but does not call `fsync` after every command. OS or hardware failure guarantees therefore depend on the platform.
- AOF is append-only and currently has no rewrite/compaction command.
- Expiration is checked lazily when a key is accessed; there is no active background expiry cycle.
- Only database 0 is supported.
- The server binds to `127.0.0.1` for safe local use.

## License

MIT. See [LICENSE](LICENSE).
