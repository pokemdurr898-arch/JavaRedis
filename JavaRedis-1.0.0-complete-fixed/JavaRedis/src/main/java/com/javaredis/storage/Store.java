package com.javaredis.storage;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Thread-safe typed in-memory data store. Each public operation is atomic. */
public final class Store {
    private static final class Entry {
        private Object value;
        private final String type;
        private long expiresAt;

        private Entry(Object value, String type) {
            this.value = value;
            this.type = type;
        }
    }

    private final Map<String, Entry> data = new ConcurrentHashMap<>();

    private Entry live(String key) {
        Entry entry = data.get(key);
        if (entry != null && entry.expiresAt > 0 && System.currentTimeMillis() >= entry.expiresAt) {
            data.remove(key, entry);
            return null;
        }
        return entry;
    }

    public synchronized String type(String key) {
        Entry entry = live(key);
        return entry == null ? "none" : entry.type;
    }

    public synchronized String get(String key) {
        Entry entry = live(key);
        if (entry == null) return null;
        requireType(entry, "string");
        return (String) entry.value;
    }

    public synchronized String set(String key, String value) {
        data.put(key, new Entry(value, "string"));
        return "OK";
    }

    public synchronized long del(String... keys) {
        long deleted = 0;
        for (String key : keys) {
            live(key);
            if (data.remove(key) != null) deleted++;
        }
        return deleted;
    }

    public synchronized boolean exists(String key) {
        return live(key) != null;
    }

    public synchronized long incrBy(String key, long amount) {
        Entry entry = live(key);
        long current = 0;
        if (entry != null) {
            requireType(entry, "string");
            try {
                current = Long.parseLong((String) entry.value);
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException("ERR value is not an integer or out of range");
            }
        }

        final long next;
        try {
            next = Math.addExact(current, amount);
        } catch (ArithmeticException exception) {
            throw new IllegalArgumentException("ERR increment or decrement would overflow");
        }

        if (entry == null) entry = new Entry(Long.toString(next), "string");
        else entry.value = Long.toString(next);
        data.put(key, entry);
        return next;
    }

    public synchronized boolean expireAt(String key, long timestampMillis) {
        Entry entry = live(key);
        if (entry == null) return false;
        entry.expiresAt = timestampMillis;
        if (timestampMillis <= System.currentTimeMillis()) data.remove(key, entry);
        return true;
    }

    public synchronized boolean persist(String key) {
        Entry entry = live(key);
        if (entry == null || entry.expiresAt == 0) return false;
        entry.expiresAt = 0;
        return true;
    }

    public synchronized long ttl(String key) {
        Entry entry = live(key);
        if (entry == null) return -2;
        if (entry.expiresAt == 0) return -1;
        return Math.max(0, (entry.expiresAt - System.currentTimeMillis()) / 1000);
    }

    public synchronized long push(String key, boolean left, String... values) {
        Entry entry = live(key);
        if (entry == null) {
            entry = new Entry(new ArrayDeque<String>(), "list");
            data.put(key, entry);
        }
        requireType(entry, "list");
        @SuppressWarnings("unchecked")
        Deque<String> list = (Deque<String>) entry.value;
        for (String value : values) {
            if (left) list.addFirst(value);
            else list.addLast(value);
        }
        return list.size();
    }

    public synchronized String pop(String key, boolean left) {
        Entry entry = live(key);
        if (entry == null) return null;
        requireType(entry, "list");
        @SuppressWarnings("unchecked")
        Deque<String> list = (Deque<String>) entry.value;
        String value = left ? list.pollFirst() : list.pollLast();
        if (list.isEmpty()) data.remove(key, entry);
        return value;
    }

    public synchronized List<String> range(String key, long start, long stop) {
        Entry entry = live(key);
        if (entry == null) return List.of();
        requireType(entry, "list");
        @SuppressWarnings("unchecked")
        Deque<String> list = (Deque<String>) entry.value;
        List<String> values = new ArrayList<>(list);
        int size = values.size();
        int from = (int) Math.max(0, Math.min(size, start < 0 ? size + start : start));
        int to = (int) Math.max(-1, Math.min(size - 1, stop < 0 ? size + stop : stop));
        if (from > to) return List.of();
        return new ArrayList<>(values.subList(from, to + 1));
    }

    public synchronized long llen(String key) {
        Entry entry = live(key);
        if (entry == null) return 0;
        requireType(entry, "list");
        @SuppressWarnings("unchecked")
        Deque<String> list = (Deque<String>) entry.value;
        return list.size();
    }

    public synchronized long hset(String key, String field, String value) {
        Entry entry = live(key);
        if (entry == null) {
            entry = new Entry(new LinkedHashMap<String, String>(), "hash");
            data.put(key, entry);
        }
        requireType(entry, "hash");
        @SuppressWarnings("unchecked")
        Map<String, String> hash = (Map<String, String>) entry.value;
        boolean isNewField = !hash.containsKey(field);
        hash.put(field, value);
        return isNewField ? 1 : 0;
    }

    public synchronized String hget(String key, String field) {
        Entry entry = live(key);
        if (entry == null) return null;
        requireType(entry, "hash");
        @SuppressWarnings("unchecked")
        Map<String, String> hash = (Map<String, String>) entry.value;
        return hash.get(field);
    }

    public synchronized long hdel(String key, String... fields) {
        Entry entry = live(key);
        if (entry == null) return 0;
        requireType(entry, "hash");
        @SuppressWarnings("unchecked")
        Map<String, String> hash = (Map<String, String>) entry.value;
        long deleted = 0;
        for (String field : fields) if (hash.remove(field) != null) deleted++;
        if (hash.isEmpty()) data.remove(key, entry);
        return deleted;
    }

    public synchronized long hexists(String key, String field) {
        Entry entry = live(key);
        if (entry == null) return 0;
        requireType(entry, "hash");
        @SuppressWarnings("unchecked")
        Map<String, String> hash = (Map<String, String>) entry.value;
        return hash.containsKey(field) ? 1 : 0;
    }

    public synchronized long hlen(String key) {
        Entry entry = live(key);
        if (entry == null) return 0;
        requireType(entry, "hash");
        @SuppressWarnings("unchecked")
        Map<String, String> hash = (Map<String, String>) entry.value;
        return hash.size();
    }

    public synchronized List<String> hgetall(String key) {
        Entry entry = live(key);
        if (entry == null) return List.of();
        requireType(entry, "hash");
        @SuppressWarnings("unchecked")
        Map<String, String> hash = (Map<String, String>) entry.value;
        List<String> result = new ArrayList<>();
        hash.forEach((field, value) -> { result.add(field); result.add(value); });
        return result;
    }

    public synchronized List<String> hkeys(String key) {
        Entry entry = live(key);
        if (entry == null) return List.of();
        requireType(entry, "hash");
        @SuppressWarnings("unchecked")
        Map<String, String> hash = (Map<String, String>) entry.value;
        return new ArrayList<>(hash.keySet());
    }

    public synchronized List<String> hvals(String key) {
        Entry entry = live(key);
        if (entry == null) return List.of();
        requireType(entry, "hash");
        @SuppressWarnings("unchecked")
        Map<String, String> hash = (Map<String, String>) entry.value;
        return new ArrayList<>(hash.values());
    }

    public synchronized long dbSize() {
        long size = 0;
        for (String key : new ArrayList<>(data.keySet())) if (live(key) != null) size++;
        return size;
    }

    public synchronized void clear() {
        data.clear();
    }

    private static void requireType(Entry entry, String expected) {
        if (!entry.type.equals(expected)) {
            throw new IllegalArgumentException("WRONGTYPE Operation against a key holding the wrong kind of value");
        }
    }
}
