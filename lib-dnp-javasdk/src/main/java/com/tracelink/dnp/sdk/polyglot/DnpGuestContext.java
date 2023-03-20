package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.pool.ReferencedObject;

public interface DnpGuestContext {

    /**
     * Initialize the DNP context with the given polyglot context.
     *
     * @param context - Polyglot context
     * @return The current DNP context, for chaining
     */
    DnpGuestContext initialize(ReferencedObject<PolyglotContext> context);

    /**
     * Get the context configuration.
     *
     * @return Configuration
     */
    ConfigurationClient configuration();

    /**
     * Get the context logger.
     *
     * @return Logger
     */
    ContextLogger log();
}
