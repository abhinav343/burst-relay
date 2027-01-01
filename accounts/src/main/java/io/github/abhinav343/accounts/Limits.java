package io.github.abhinav343.accounts;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Counts requests for each address. Everyone has a bucket that fills up again evenly over a minute, and each request takes one out.
 */
final class Limits {
    private record Bucket(double left, Instant at) {}

    private final int perMinute;
    private final InstantSource clock;
    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();
    private final AtomicReference<Instant> swept = new AtomicReference<>(Instant.EPOCH);

    Limits(int perMinute, InstantSource clock) {
        this.perMinute = perMinute;
        this.clock = clock;
    }

    /** Takes one request out of the bucket. If it is empty, says how long to wait for the next. */
    Duration waitFor(String address) {
        var who = name(address);
        if (who.isEmpty()) {
            return Duration.ZERO;
        }
        var now = clock.instant();
        sweep(now);
        var wait = new Duration[] {Duration.ZERO};
        buckets.compute(who, (_, b) -> {
            var left = b == null ? perMinute : filled(b, now);
            if (left >= 1) {
                return new Bucket(left - 1, now);
            }
            wait[0] = Duration.ofMillis((long) Math.ceil((1 - left) * 60_000 / perMinute));
            return new Bucket(left, now);
        });
        return wait[0];
    }

    private double filled(Bucket b, Instant now) {
        return Math.min(perMinute, b.left + Duration.between(b.at, now).toMillis() * perMinute / 60_000.0);
    }

    /** Forgets everybody whose bucket is full again. */
    private void sweep(Instant now) {
        var last = swept.get();
        if (Duration.between(last, now).toSeconds() >= 60 && swept.compareAndSet(last, now)) {
            buckets.values().removeIf(b -> filled(b, now) >= perMinute);
        }
    }

    int size() {
        return buckets.size();
    }

    /** Our own computer and network are not limited. In IPv6 one home has a whole /64, so that counts as one. */
    private static String name(String address) {
        InetAddress a;
        try {
            a = InetAddress.ofLiteral(address);
        } catch (IllegalArgumentException _) {
            return "";
        }
        if (a.isLoopbackAddress() || a.isSiteLocalAddress() || a.isLinkLocalAddress()) {
            return "";
        }
        return a instanceof Inet6Address ? Arrays.toString(Arrays.copyOf(a.getAddress(), 8)) : a.getHostAddress();
    }
}
