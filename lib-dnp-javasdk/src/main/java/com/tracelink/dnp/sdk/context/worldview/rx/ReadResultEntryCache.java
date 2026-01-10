package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class ReadResultEntryCache {

    private final ConcurrentHashMap<String, ReadResultEntry> cache;

    public ReadResultEntryCache() {
        this.cache = new ConcurrentHashMap<>();
    }

    public void put(String key, ReadResultEntry value) {
        cache.put(key, value);
    }

    public ReadResultEntry get(String key) {
        return cache.get(key);
    }

    public boolean contains(String key) {
        return cache.containsKey(key);
    }

    public void remove(String key) {
        cache.remove(key);
    }

    public void clear() {
        cache.clear();
    }

    public int cacheSize() {
        return cache.size();
    }

    public Set<String> keySet() {
        return cache.keySet();
    }
}
