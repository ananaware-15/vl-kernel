package com.tracelink.dnp.sdk.pubsub;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;

import java.util.Map;
import java.util.Optional;

public class VerticleMessengerRegistry {

    private static final Map<Integer, VerticleMessenger> MESSENGER_MAP = Maps.newHashMap();

    private VerticleMessengerRegistry() {
    }

    /**
     * Register a messenger.
     *
     * @param moduleContext - Module context
     * @param messenger     - Messenger
     */
    public static void register(ModuleContext moduleContext, VerticleMessenger messenger) {
        MESSENGER_MAP.put(moduleContext.moduleHash(), messenger);
    }

    /**
     * Unregister a messenger.
     *
     * @param moduleContext - Module context
     */
    public static void unregister(ModuleContext moduleContext) {
        MESSENGER_MAP.remove(moduleContext.moduleHash());
    }

    /**
     * Get a messenger.
     *
     * @param moduleContext - Module context
     * @return Optional messenger
     */
    public static Optional<VerticleMessenger> get(ModuleContext moduleContext) {
        return Optional.ofNullable(MESSENGER_MAP.get(moduleContext.moduleHash()));
    }

    /**
     * Clear the map (for unit tests).
     */
    static void clear() {
        MESSENGER_MAP.clear();
    }
}
