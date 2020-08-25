package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.Context;

import java.util.Map;

public interface GraalContextPool {

    /**
     * Borrow a context from the pool.
     *
     * @return Pooled context
     */
    Try<Context> borrowContext();

    /**
     * Return a context to the pool.
     *
     * @param context - Context which was retrieved using {@code borrowContext}
     * @return Void on success, Exception on error
     */
    Try<Void> returnContext(Context context);

    /**
     * Get a snapshot of the current pool stats.
     *
     * @return Pool stats
     */
    Map<String, Object> getStats();

    /**
     * Get a copy of the configuration used to create the pool.
     *
     * @return Pool configuration
     */
    Map<String, Object> getConfig();

    /**
     * Create a new pool builder.
     *
     * @return New context pool builder.
     */
    static GraalContextPoolBuilder builder() {
        return new GraalContextPoolBuilder();
    }
}
