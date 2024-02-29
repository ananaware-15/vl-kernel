package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.logging.ContextLogger;

public interface PolyglotEngine extends AutoCloseable {

    /**
     * Initialize the engine.
     *
     * @param builder - Engine builder
     * @return The current engine, for chaining
     */
    PolyglotEngine initialize(PolyglotEngineBuilder builder);

    /**
     * Close the engine.
     */
    void close();

    /**
     * Create a new PolyglotContext.
     *
     * @return New PolyglotContext
     */
    PolyglotContext newContext();

    /**
     * Create a new PolyglotContext.
     *
     * @param logger - Context logger
     * @return New PolyglotContext
     */
    PolyglotContext newContext(ContextLogger logger);

    /**
     * Create a new engine builder.
     *
     * @return New builder
     */
    static PolyglotEngineBuilder builder() {
        return new PolyglotEngineBuilder();
    }
}
