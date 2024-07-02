package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.sdk.pool.ObjectPoolOptions;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Map;

public interface PolyglotConfig {

    long DEFAULT_EXEC_TIMEOUT = 10 * 60 * 1000;    // 10 minutes

    /**
     * Get the execution timeout.
     *
     * @param client - Configuration client
     * @return Execution timeout
     */
    long getExecuteTimeout(ConfigurationClient client);

    /**
     * Get the object pool options from the module config.
     *
     * @param config - Module config
     * @return ObjectPoolOptions
     */
    ObjectPoolOptions getObjectPoolOptions(JsonObject config);

    /**
     * Get the debug options.
     *
     * @param client - Configuration client
     * @return Debug options
     */
    EngineDebugOptions getDebugOptions(ConfigurationClient client);

    /**
     * Get the debug options.
     *
     * @param config - Config map
     * @return Debug options
     */
    EngineDebugOptions getDebugOptions(Map<String, Object> config);

    /**
     * Create a new config builder.
     *
     * @return New builder
     */
    static PolyglotConfigBuilder builder() {
        return new PolyglotConfigBuilder();
    }
}
