package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.pool.BottomlessContextPool;
import com.tracelink.dnp.sdk.graal.pool.SingletonContextPool;
import com.tracelink.dnp.sdk.graal.pool.StandardContextPool;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.collections4.MapUtils;

import java.util.Map;

public class GraalContextPoolBuilder {

    /**
     * Pool type to build
     */
    public enum PoolType {
        STANDARD,
        BOTTOMLESS,
        SINGLETON
    }

    private GraalEngine engine;
    private String deployedAt;
    private Map<String, Object> config = Maps.newHashMap();
    private String name;
    private ContextLogger logger;

    GraalContextPoolBuilder() {
    }

    /**
     * Use the given engine for creating contexts needed by the pool.
     *
     * @param engine - Graal engine
     * @return The current builder instance, for chaining
     */
    public GraalContextPoolBuilder withEngine(GraalEngine engine) {
        this.engine = engine;
        return this;
    }

    /**
     * Configure the pool using the configMap of the given module.
     *
     * @param moduleContext - Module context to use for configuration
     * @return The current builder instance, for chaining
     */
    public GraalContextPoolBuilder withModuleContext(ModuleContext moduleContext) {
        return Try.ofNullable(moduleContext)
                .peek(ctx -> deployedAt = ctx.getDeployedAt())
                .map(ModuleContext::getConfigMap)
                .map(this::withConfig)
                .orElse(this);
    }

    /**
     * Configure the pool using the given configuration.
     *
     * @param config - Pool configuration
     * @return The current builder instance, for chaining
     */
    public GraalContextPoolBuilder withConfig(Map<String, Object> config) {
        this.config = config;
        return this;
    }

    /**
     * Configure the pool name.
     *
     * @param name - Pool name
     * @return The current builder instance, for chaining
     */
    public GraalContextPoolBuilder withName(String name) {
        this.name = name;
        return this;
    }

    /**
     * Set the logger for the pool.
     *
     * @param logger - Context logger
     * @return The current builder instance, for chaining
     */
    public GraalContextPoolBuilder withLogger(ContextLogger logger) {
        this.logger = logger;
        return this;
    }

    /**
     * Create the context pool.
     *
     * @param poolType - Pool type
     * @return Newly created context pool
     */
    public GraalContextPool build(PoolType poolType) {
        if (engine == null) {
            throw new IllegalArgumentException("GraalEngine required");
        }

        config = MapUtils.emptyIfNull(config);

        GraalContextPool pool;
        switch (poolType) {
            case STANDARD:
            default:
                pool = new StandardContextPool(name, engine, config, deployedAt, logger);
                break;

            case BOTTOMLESS:
                pool = new BottomlessContextPool(name, engine, config, deployedAt, logger);
                break;

            case SINGLETON:
                pool = new SingletonContextPool(name, engine, config, deployedAt, logger);
                break;
        }

        return pool;
    }
}
