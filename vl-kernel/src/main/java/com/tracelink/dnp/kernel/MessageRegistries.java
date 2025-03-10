package com.tracelink.dnp.kernel;

import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class MessageRegistries {

    private static final MessageRegistries INSTANCE = new MessageRegistries();
    private MPFMessagePipelineManagerRegistry pipelineManagerRegistry;
    private Map<String, TLMessageHandlerRegistry> messageHandlerRegistries;

    private MessageRegistries() {
    }

    /**
     * Initialize the registries.
     */
    public static void init() {
        INSTANCE.pipelineManagerRegistry = MPFMessagePipelineManagerRegistry.getInstance();
        INSTANCE.messageHandlerRegistries = new ConcurrentHashMap<>();
    }

    /**
     * Get the registries.
     *
     * @return Registries
     */
    public static Pair<MPFMessagePipelineManagerRegistry, Map<String, TLMessageHandlerRegistry>> get() {
        return Pair.of(INSTANCE.pipelineManagerRegistry, INSTANCE.messageHandlerRegistries);
    }

    /**
     * Set the registries.  For the unit tests.
     *
     * @param registry    - Pipeline manager registry
     * @param registryMap - Message handler registry map
     */
    static void set(MPFMessagePipelineManagerRegistry registry, Map<String, TLMessageHandlerRegistry> registryMap) {
        INSTANCE.pipelineManagerRegistry = registry;
        INSTANCE.messageHandlerRegistries = registryMap;
    }
}
