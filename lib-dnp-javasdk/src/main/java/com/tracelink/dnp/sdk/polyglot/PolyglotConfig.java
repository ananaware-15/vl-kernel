package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;

import java.util.Map;

public interface PolyglotConfig {

    /**
     * Get the execution timeout.
     *
     * @param client - Configuration client
     * @return Execution timeout
     */
    long getExecuteTimeout(ConfigurationClient client);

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
