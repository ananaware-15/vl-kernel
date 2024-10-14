package com.tracelink.dnp.sdk.tracing;

import io.opentelemetry.context.Context;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class LocalOTelContextMap {

    private static final ConcurrentMap<String, Context> INSTANCE = new ConcurrentHashMap<>();

    /**
     * Put an OpenTelemetry Context in the local map.
     *
     * @param key   - Event Processing ID (randomly generated ID for each event)
     * @param value - OpenTelemetry Context for the event processing operation
     */
    public static void put(String key, Context value) {
        INSTANCE.put(key, value);
    }

    /**
     * Get an OpenTelemetry Context from the local map.
     *
     * @param key - Event Processing ID (randomly generated ID for each event)
     * @return OpenTelemetry Context for the event processing operation
     */
    public static Context get(String key) {
        return INSTANCE.get(key);
    }

    /**
     * Remove an OpenTelemetry Context from the local map.
     *
     * @param key - Event Processing ID (randomly generated ID for each event)
     */
    public static void remove(String key) {
        INSTANCE.remove(key);
    }
}
