package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.refcount.ReferenceCountedObjectFactory;
import io.reactivex.Single;

public interface PolyglotExecutor {

    /**
     * Get a context from the pool and use it to execute the given source.
     *
     * @param factory             - Factory used to create polyglot context to use for execution
     * @param dnpContext          - DNP context
     * @param source              - Source to execute
     * @param timeoutMs           - Execution timeout
     * @param forceReleaseContext - Forcibly release the polyglot context once execution completes
     * @param functionName        - Name of function to execute
     * @param functionArgs        - Function arguments
     * @return Execution result as a String
     */
    Single<String> execute(ReferenceCountedObjectFactory<? extends PolyglotContext> factory,
                           DnpGuestContext dnpContext,
                           PolyglotSource source,
                           long timeoutMs,
                           boolean forceReleaseContext,
                           String functionName,
                           Object... functionArgs);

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
