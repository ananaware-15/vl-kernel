package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.pool.StandardContextPool;
import org.apache.commons.collections4.MapUtils;

import java.util.Map;
import java.util.Optional;

public class GraalContextPoolBuilder {

    private GraalEngine engine;
    private Map<String, Object> config = Maps.newHashMap();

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
        return Optional.ofNullable(moduleContext)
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
     * Create the context pool.
     *
     * @return Newly created context pool
     */
    public GraalContextPool build() {
        if (engine == null) {
            throw new IllegalArgumentException("GraalEngine required");
        }

        config = MapUtils.emptyIfNull(config);
        return new StandardContextPool(engine, config);
    }
}
