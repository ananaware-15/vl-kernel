package com.tracelink.dnp.kernel;

import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import org.apache.commons.lang3.tuple.Pair;

public class MessageRegistries {

    private static final MessageRegistries INSTANCE = new MessageRegistries();
    private MPFMessagePipelineManagerRegistry pipelineManagerRegistry;
    private TLMessageHandlerRegistry messageHandlerRegistry;

    private MessageRegistries() {
    }

    /**
     * Initialize the registries.
     */
    public static void init() {
        INSTANCE.pipelineManagerRegistry = new MPFMessagePipelineManagerRegistry();
        INSTANCE.messageHandlerRegistry = new TLMessageHandlerRegistry();
    }

    /**
     * Get the registries.
     *
     * @return Registries
     */
    public static Pair<MPFMessagePipelineManagerRegistry, TLMessageHandlerRegistry> get() {
        return Pair.of(INSTANCE.pipelineManagerRegistry, INSTANCE.messageHandlerRegistry);
    }
}
