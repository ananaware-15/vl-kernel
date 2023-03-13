package com.tracelink.dnp.sdk.polyglot;

public interface PolyglotEngine {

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
     * Create a new engine builder.
     *
     * @return New builder
     */
    static PolyglotEngineBuilder builder() {
        return new PolyglotEngineBuilder();
    }
}
