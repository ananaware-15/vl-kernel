package com.tracelink.dnp.sdk.context.cache.js;

import org.graalvm.polyglot.Value;

public class CacheEntry<T> {

    private final T value;

    CacheEntry(T value) {
        this.value = value;
    }

    public Value getValue() {
        return Value.asValue(value);
    }
}
