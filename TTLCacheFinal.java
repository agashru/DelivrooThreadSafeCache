package org.example.ThreadSafeCache;

import java.io.Closeable;
import java.util.Iterator;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.*;
import java.util.function.Function;

public class TTLCacheFinal<K,V> implements Closeable {

    // -------------------------------------------------------------------------
    // Entry — immutable value holder with expiry deadline
    // -------------------------------------------------------------------------
    private static final class Entry<V> {
        final V     value;
        final long  expiryNanos;   // absolute deadline via System.nanoTime()

        Entry(V value, long ttlMillis) {
            this.value       = value;
            this.expiryNanos = System.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos(ttlMillis);
        }

        boolean isExpired() {
            return System.nanoTime() > expiryNanos;
        }
    }

    // -------------------------------------------------------------------------
    // Expiry Wheel constants
    // -------------------------------------------------------------------------
    private static final int BUCKET_MS   = 100;   // resolution: 100ms per slot
    private static final int NUM_BUCKETS = 6000;  // 6000 × 100ms = 10 min total

    // -------------------------------------------------------------------------
    // Core state
    // -------------------------------------------------------------------------
    private final ConcurrentHashMap<K, Entry<V>> store;
    private final long                            defaultTtlMillis;
    private final Function<K, V> loader;           // nullable

    // Expiry wheel — circular array of key sets, one per 100ms slot
    @SuppressWarnings("unchecked")
    private final Set<K>[] wheel = new Set[NUM_BUCKETS];

    // Tracks which wheel slot was last swept — avoids double-sweeping same slot
    private int lastSweptSlot = -1;

    // Per-key locks for stampede prevention (only used when loader != null)
    private final ConcurrentHashMap<K, Object> keyLocks = new ConcurrentHashMap<>();

    private final ScheduledExecutorService cleaner;

    // -------------------------------------------------------------------------
    // Constructors
    // -------------------------------------------------------------------------
    public TTLCacheFinal(long defaultTtlMillis) {
        this(defaultTtlMillis, null);
    }

    public TTLCacheFinal(long defaultTtlMillis, Function<K, V> loader) {
        if (defaultTtlMillis <= 0)
            throw new IllegalArgumentException("TTL must be > 0");

        this.defaultTtlMillis = defaultTtlMillis;
        this.loader           = loader;
        this.store            = new ConcurrentHashMap<>();

        // Initialise every wheel slot with a thread-safe Set
        for (int i = 0; i < NUM_BUCKETS; i++) {
            wheel[i] = ConcurrentHashMap.newKeySet();
        }

        // Background cleaner — daemon thread, runs every BUCKET_MS
        this.cleaner = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ttl-cache-cleaner");
            t.setDaemon(true);   // JVM can exit without waiting for this thread
            return t;
        });

        cleaner.scheduleAtFixedRate(
                this::sweepCurrentSlot,
                BUCKET_MS, BUCKET_MS, TimeUnit.MILLISECONDS
        );
    }

    // -------------------------------------------------------------------------
    // get — lazy expiry + optional read-through
    // -------------------------------------------------------------------------
    public V get(K key) {
        Entry<V> entry = store.get(key);

        if (entry != null) {
            if (!entry.isExpired()) return entry.value;  // ✅ HIT

            // Lazy expiry: CAS remove — safe if another thread just wrote a fresh entry
            store.remove(key, entry);
        }

        // MISS — load from source if loader provided
        if (loader != null) return loadWithStampedeProtection(key);
        return null;
    }

    // -------------------------------------------------------------------------
    // put — registers key in store AND expiry wheel
    // -------------------------------------------------------------------------
    public void put(K key, V value) {
        put(key, value, defaultTtlMillis);
    }

    public void put(K key, V value, long ttlMillis) {
        Objects.requireNonNull(key, "key must not be null");
        if (ttlMillis <= 0) throw new IllegalArgumentException("TTL must be > 0");

        store.put(key, new Entry<>(value, ttlMillis));

        // Register key in the wheel slot where it will expire
        // Stale references from re-puts are harmless — cleaner calls isExpired() before removing
        wheel[expirySlot(ttlMillis)].add(key);
    }

    // -------------------------------------------------------------------------
    // delete / containsKey
    // -------------------------------------------------------------------------
    public boolean delete(K key) {
        return store.remove(key) != null;
    }

    public boolean containsKey(K key) {
        Entry<V> e = store.get(key);
        return e != null && !e.isExpired();
    }

    // -------------------------------------------------------------------------
    // Expiry Wheel — cleaner
    //
    // Called every BUCKET_MS (100ms) by the scheduler.
    // Only sweeps ONE slot — the slot whose time window is NOW.
    //
    // Complexity: O(keys expiring in this 100ms window) — NOT O(total keys)
    //
    // Example with currentTimeMs = 1000ms, BUCKET_MS = 100:
    //   currentSlot = 1000 / 100 % 6000 = slot 10
    //   → sweep wheel[10] only
    //   → keys inserted with TTL that mapped to slot 10 are checked
    // -------------------------------------------------------------------------
    private void sweepCurrentSlot() {
        int slot = currentSlot();

        // Guard: don't sweep the same slot twice in the same tick
        if (lastSweptSlot == slot) {
            return;
        }
        lastSweptSlot = slot;

        Set<K> keys = wheel[slot];
        if (keys.isEmpty()) return;

        // Iterate the slot — remove expired keys from store
        Iterator<K> it = keys.iterator();
        while (it.hasNext()) {
            K key = it.next();
            Entry<V> entry = store.get(key);
            if (entry == null || entry.isExpired()) {
                store.remove(key);   // entry gone or expired — evict
            }
            it.remove();             // always clear the wheel reference
        }
    }

    // -------------------------------------------------------------------------
    // Wheel index helpers
    //
    // expirySlot(ttlMillis):
    //   currentTimeMs = 1000, ttlMillis = 500, BUCKET_MS = 100
    //   nowSlot    = 1000 / 100       = 10
    //   ttlSlots   = 500  / 100       = 5
    //   expirySlot = (10 + 5) % 6000  = slot 15  ← key goes here
    //
    // currentSlot():
    //   currentTimeMs = 1500
    //   slot = 1500 / 100 % 6000     = slot 15  ← cleaner sweeps this
    //
    // Wraparound example:
    //   currentTimeMs = 599_900, ttlMillis = 500
    //   nowSlot    = 5999
    //   ttlSlots   = 5
    //   expirySlot = (5999 + 5) % 6000 = slot 4  ← wraps to start of wheel
    // -------------------------------------------------------------------------
    private int expirySlot(long ttlMillis) {
        long nowSlot  = System.currentTimeMillis() / BUCKET_MS;
        long ttlSlots = (ttlMillis + BUCKET_MS - 1) / BUCKET_MS; // ceiling division
        return (int) ((nowSlot + ttlSlots) % NUM_BUCKETS);
    }

    private int currentSlot() {
        return (int) ((System.currentTimeMillis() / BUCKET_MS) % NUM_BUCKETS);
    }

    // -------------------------------------------------------------------------
    // Stampede prevention
    //
    // Problem:  100 threads all miss "user:42" simultaneously → 100 DB calls
    //
    // Solution: per-key lock + double-check pattern
    //   Step 1 — computeIfAbsent ensures all threads for "user:42" share ONE lock object
    //   Step 2 — synchronized serializes those threads at the door
    //   Step 3 — double-check inside: first thread loads, rest find it cached
    //
    // Different keys (e.g. "user:99") get DIFFERENT lock objects → load in parallel ✅
    // -------------------------------------------------------------------------
    private V loadWithStampedeProtection(K key) {
        Object lock = keyLocks.computeIfAbsent(key, k -> new Object());
        synchronized (lock) {
            try {
                // Double-check — another thread may have loaded while we waited
                Entry<V> entry = store.get(key);
                if (entry != null && !entry.isExpired()) return entry.value;

                // Only ONE thread reaches the loader per key
                V value = loader.apply(key);
                if (value != null) put(key, value);
                return value;

            } finally {
                // CAS remove — safe even if another thread already replaced this lock
                keyLocks.remove(key, lock);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Shutdown
    // -------------------------------------------------------------------------
    @Override
    public void close() {
        // Closeable.close() — no checked exception thrown, no noise at call sites
        cleaner.shutdown();
        try {
            cleaner.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            cleaner.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    // -------------------------------------------------------------------------
    // Demo
    // -------------------------------------------------------------------------
    public static void main(String[] args) throws Exception {

        // --- Basic TTL ---
        System.out.println("=== Basic TTL (expiry wheel active) ===");
        try (TTLCache<String, String> cache = new TTLCache<>(300)) {
            cache.put("session:a", "alice");
            cache.put("session:b", "bob", 100);  // shorter custom TTL

            System.out.println("session:a → " + cache.get("session:a")); // alice
            System.out.println("session:b → " + cache.get("session:b")); // bob

            Thread.sleep(150);
            System.out.println("\nAfter 150ms:");
            System.out.println("session:b → " + cache.get("session:b")); // null (expired)
            System.out.println("session:a → " + cache.get("session:a")); // alice (alive)

            Thread.sleep(200);
            System.out.println("\nAfter 350ms total:");
            System.out.println("session:a → " + cache.get("session:a")); // null (expired)
        }

        // --- Read-through + stampede prevention ---
        System.out.println("\n=== Stampede Prevention ===");
        var dbCalls = new java.util.concurrent.atomic.AtomicInteger();

        try (TTLCache<Integer, String> cache = new TTLCache<>(2000, key -> {
            dbCalls.incrementAndGet();
            sleep(30);  // simulate DB latency
            return "row_" + key;
        })) {
            var latch = new CountDownLatch(20);
            var pool  = Executors.newFixedThreadPool(20);

            // 20 threads all miss key 42 at the same time
            for (int i = 0; i < 20; i++) {
                pool.submit(() -> { cache.get(42); latch.countDown(); });
            }
            latch.await();
            pool.shutdown();

            System.out.println("DB calls (expect 1–2): " + dbCalls.get());
            System.out.println("Cached value: "          + cache.get(42));
        }

        // --- Wheel cleaner in action ---
        System.out.println("\n=== Wheel Cleaner ===");
        try (TTLCache<Integer, String> cache = new TTLCache<>(150)) {
            for (int i = 0; i < 10; i++) cache.put(i, "v" + i);
            System.out.println("Keys present: 0–9");

            Thread.sleep(300); // wait for wheel cleaner to sweep

            long alive = 0;
            for (int i = 0; i < 10; i++) if (cache.containsKey(i)) alive++;
            System.out.println("Keys alive after 300ms: " + alive + " (expect 0)");
        }
    }

    private static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
