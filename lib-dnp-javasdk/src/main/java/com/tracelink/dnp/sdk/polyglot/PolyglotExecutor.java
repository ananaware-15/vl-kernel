package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.reactivex.Single;

public interface PolyglotExecutor {

    /**
     * Execute source via the context.
     *
     * @param context      - Polyglot context to use for execution
     * @param source       - Source to execute
     * @param logger       - Logger
     * @param timeoutMs    - Execution timeout
     * @param functionName - Name of function to execute
     * @param functionArgs - Function arguments
     * @return Execution result as a String
     */
    Single<String> execute(PolyglotContext context,
                           PolyglotSource source,
                           ContextLogger logger,
                           long timeoutMs,
                           String functionName,
                           Object... functionArgs);

    /**
     * Create a new PolyglotExecutor builder.
     *
     * @return PolyglotExecutor builder
     */
    static PolyglotExecutorBuilder builder() {
        return new PolyglotExecutorBuilder();
    }
}
