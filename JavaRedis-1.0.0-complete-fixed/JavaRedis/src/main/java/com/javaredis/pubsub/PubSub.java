package com.javaredis.pubsub;

import com.javaredis.protocol.Resp;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/** Thread-safe channel registry for Redis-style publish/subscribe messaging. */
public final class PubSub {
    public static final class Subscriber {
        private static final AtomicLong IDS = new AtomicLong();

        public final long id = IDS.incrementAndGet();
        public final OutputStream out;
        public final Set<String> channels = ConcurrentHashMap.newKeySet();

        public Subscriber(OutputStream out) {
            this.out = out;
        }

        public synchronized void send(String channel, String message) throws IOException {
            Resp.array(out, List.of("message", channel, message));
            out.flush();
        }
    }

    private final ConcurrentMap<String, Set<Subscriber>> channels = new ConcurrentHashMap<>();

    public int subscribe(Subscriber subscriber, String channel) {
        channels.computeIfAbsent(channel, ignored -> ConcurrentHashMap.newKeySet()).add(subscriber);
        subscriber.channels.add(channel);
        return subscriber.channels.size();
    }

    public int unsubscribe(Subscriber subscriber, String channel) {
        if (channel == null) {
            for (String subscribed : new ArrayList<>(subscriber.channels)) {
                unsubscribe(subscriber, subscribed);
            }
            return 0;
        }

        Set<Subscriber> subscribers = channels.get(channel);
        if (subscribers != null) {
            subscribers.remove(subscriber);
            if (subscribers.isEmpty()) channels.remove(channel, subscribers);
        }
        subscriber.channels.remove(channel);
        return subscriber.channels.size();
    }

    public long publish(String channel, String message) {
        Set<Subscriber> subscribers = channels.get(channel);
        if (subscribers == null) return 0;

        long delivered = 0;
        for (Subscriber subscriber : subscribers) {
            try {
                subscriber.send(channel, message);
                delivered++;
            } catch (IOException exception) {
                unsubscribe(subscriber, channel);
            }
        }
        return delivered;
    }

    public int countChannel(String channel) {
        Set<Subscriber> subscribers = channels.get(channel);
        return subscribers == null ? 0 : subscribers.size();
    }

    public List<String> channelNames() {
        return List.copyOf(channels.keySet());
    }
}
