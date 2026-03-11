package org.example.ThreadSafeCache;

import java.io.Closeable;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

public class TTLCache<K, V> implements Closeable {


    private static final  class Entry<V>{
        private final V value;
        private final long expiryNanos;

        private Entry(V value, long ttlMillis){
            this.value = value;
            this.expiryNanos =System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ttlMillis);
        }

        private boolean isExpired() {
            return System.nanoTime() > expiryNanos;
        }
    }

    // Per-key locks — stampede prevention (only when loader != null)
    private final ConcurrentHashMap<K, Object> keyLocks = new ConcurrentHashMap<>();

    private final ConcurrentHashMap<K, Entry<V>> cache;
    private final Function<K,V> loader;
    private final long defaultTtlMillis;
    private final ScheduledExecutorService cleaner;

    public TTLCache(long defaultTtlMillis) {
        this(defaultTtlMillis, null);
    }

    public TTLCache(long defaultTtlMillis, Function<K, V> loader) {
        if (defaultTtlMillis <= 0)
            throw new IllegalArgumentException("TTL must be > 0");
        this.defaultTtlMillis = defaultTtlMillis;
        this.loader = loader;
        this.cache = new ConcurrentHashMap<>();
        this.cleaner = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "ttl-cache-cleaner");
            t.setDaemon(true);
            return t;
        });
        cleaner.scheduleAtFixedRate(this::removeExpiredEntries,1, 1, TimeUnit.SECONDS);
    }

    // ------------------------------------------------------------------
    // Background cleaner — O(N), works fine at small scale
    // Production upgrade: expiry wheel (see sketch below)
    // ------------------------------------------------------------------
    private void removeExpiredEntries() {
        cache.entrySet().removeIf(e -> e.getValue().isExpired());
    }

    public V get(K key){
        Entry<V> entry = cache.get(key);

        if(entry != null){
            if(!entry.isExpired()){
                return entry.value; //hit
            }
            cache.remove(key,entry); // CAS remove — safe under concurrency
        }
        if(loader != null){
            return loadWithStampedeProtection(key);
        }
        return  null;
    }

    private V loadWithStampedeProtection(K key) {
       Object lock =  keyLocks.computeIfAbsent(key , keyLock -> new Object());
       synchronized (lock){
           try {
               Entry<V> entry = cache.get(key);
               if (entry != null && !entry.isExpired()) {
                   return entry.value;
               }

               // We are the one thread that actually calls the loader
               V value = loader.apply(key);
               if (value != null) {
                   put(key, value);
               }
               return value;
           } finally {
               keyLocks.remove(key, lock);
           }
       }
    }

    public void put(K key, V value){
        put(key, value, defaultTtlMillis);
    }

    public void put(K key, V value, long ttlMillis) {
        Objects.requireNonNull(key, "key must not be null");
        if (ttlMillis <= 0){
            throw new IllegalArgumentException("TTL must be > 0");
        }
        cache.put(key, new Entry<>(value, ttlMillis));
    }

    public boolean delete(K key) {
        return cache.remove(key) != null;
    }

    public boolean containsKey(K key) {
        Entry<V> e = cache.get(key);
        return e != null && !e.isExpired();
    }


    // ------------------------------------------------------------------
    // EXPIRY WHEEL SKETCH
    // (Talk through with interviewer — don't need to fully implement)
    //
    // Goal: Replace O(N) cleaner scan with O(expired-in-window)
    //
    // Structure:
    //   Set<K>[] wheel  — circular array of NUM_BUCKETS sets
    //   Each bucket covers BUCKET_MS milliseconds
    //
    // On put(key, ttl):
    //   int idx = (currentTimeMs/BUCKET_MS + ttl/BUCKET_MS) % NUM_BUCKETS
    //   wheel[idx].add(key)
    //
    // Cleaner (every BUCKET_MS):
    //   int idx = (currentTimeMs / BUCKET_MS) % NUM_BUCKETS
    //   for each key in wheel[idx]:
    //       if store.get(key).isExpired() → store.remove(key)
    //   wheel[idx].clear()
    //
    // Tradeoff: keys refreshed with put() can leave stale references
    // in old buckets → check isExpired() before removing (already done above)
    // ------------------------------------------------------------------
    private static final int BUCKET_MS   = 100;
    private static final int NUM_BUCKETS = 6000;  // covers 10 minutes

    @Override
    public void close()  {
        cleaner.shutdown();
        try {
            cleaner.awaitTermination(2, TimeUnit.SECONDS);
        }catch (InterruptedException ex){
            cleaner.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
