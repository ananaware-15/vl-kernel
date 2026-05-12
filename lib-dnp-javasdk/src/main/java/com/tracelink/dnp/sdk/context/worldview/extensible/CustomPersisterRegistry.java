package com.tracelink.dnp.sdk.context.worldview.extensible;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Module-scoped registry mapping custom persister types to runtime
 * implementations.
 */
public class CustomPersisterRegistry {
    private final ContextLogger logger;
    private final Map<String, CustomPersister> persisters = new ConcurrentHashMap<>();

    /**
     * Creates a registry with a logger for registration tracing.
     *
     * @param logger the logger to use for debug output
     */
    public CustomPersisterRegistry(ContextLogger logger) {
        this.logger = logger;
    }

    /**
     * Registers a custom persister for a module-specific type.
     *
     * @param type the configured custom persister type
     * @param persister the runtime persister implementation
     */
    public void register(String type, CustomPersister persister) {
        if (type == null || type.isBlank()) {
            throw new IllegalArgumentException("Custom persister type cannot be null or empty");
        }
        if (persister == null) {
            throw new IllegalArgumentException("Custom persister cannot be null");
        }

        CustomPersister existing = persisters.putIfAbsent(type, persister);
        if (existing != null) {
            throw new IllegalStateException("Duplicate custom persister registration for type: " + type);
        }
        logger.debug("Registered custom persister type {}", type);
    }

    /**
     * Retrieves the custom persister registered for the supplied type.
     *
     * @param type the configured custom persister type
     * @return the matching runtime persister
     */
    public CustomPersister getRequired(String type) {
        CustomPersister persister = persisters.get(type);
        if (persister == null) {
            throw new IllegalArgumentException("No custom persister registered for type: " + type);
        }
        logger.debug("Resolved custom persister type {}", type);
        return persister;
    }
}
