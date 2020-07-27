package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.graalvm.polyglot.Context;

import java.util.Map;

public class GraalContextPool {

    private static final int DEFAULT_MIN_IDLE = 1;
    private static final int DEFAULT_MAX_IDLE = 4;
    private static final int DEFAULT_MAX_TOTAL = 20;

    private final GenericObjectPool<Context> contextPool;

    /**
     * Construct a Graal Context pool.
     *
     * @param engine        - Graal engine
     * @param moduleContext - Module context, for configuration
     */
    public GraalContextPool(GraalEngine engine, ModuleContext moduleContext) {

        int jsContextMinIdle = DEFAULT_MIN_IDLE;
        int jsContextMaxIdle = DEFAULT_MAX_IDLE;
        int jsContextMaxTotal = DEFAULT_MAX_TOTAL;
        if (moduleContext != null) {
            Map<String, Object> configMap = moduleContext.getConfigMap();
            jsContextMinIdle = MapUtils.getInteger(configMap, "jsContextMinIdle", DEFAULT_MIN_IDLE);
            jsContextMaxIdle = MapUtils.getInteger(configMap, "jsContextMaxIdle", DEFAULT_MAX_IDLE);
            jsContextMaxTotal = MapUtils.getInteger(configMap, "jsContextMaxTotal", DEFAULT_MAX_TOTAL);
        }

        var config = new GenericObjectPoolConfig<Context>();
        config.setMinIdle(jsContextMinIdle);
        config.setMaxIdle(jsContextMaxIdle);
        config.setMaxTotal(jsContextMaxTotal);
        config.setBlockWhenExhausted(false);

        var factory = new GraalContextFactory(engine);

        this.contextPool = new GenericObjectPool<>(factory, config);
    }

    /**
     * Borrow a context from the pool.
     *
     * @return Pooled context
     */
    public Try<Context> borrowContext() {
        return Try.of(() -> contextPool.borrowObject(0))
                .mapException(ex -> new ServiceTemporaryUnavailableException("Unable to allocate JS context"));
    }

    /**
     * Return a context to the pool.
     *
     * @param context - Context which was retrieved using {@code borrowContext}
     * @return Void on success, Exception on error
     */
    public Try<Void> returnContext(Context context) {
        return Try.run(() -> contextPool.returnObject(context));
    }

    /**
     * Get a snapshot of the current pool stats.
     *
     * @return Pool stats
     */
    public Map<String, Object> getStats() {
        return Map.of(
                "numActive", contextPool.getNumActive(),
                "numIdle", contextPool.getNumIdle()
        );
    }
}
