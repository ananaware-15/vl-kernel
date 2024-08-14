package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;

public interface DnpGuestContext {

    /**
     * Initialize the DNP context with the given polyglot context.
     *
     * @param contextRef - Polyglot context reference
     * @return The current DNP context, for chaining
     */
    DnpGuestContext initialize(ReferenceCountedEnvelope<? extends PolyglotContext> contextRef);

    /**
     * Get the context configuration.
     *
     * @return Configuration
     */
    ConfigurationClient config();

    /**
     * Get the context logger.
     *
     * @return Logger
     */
    ContextLogger log();
}
