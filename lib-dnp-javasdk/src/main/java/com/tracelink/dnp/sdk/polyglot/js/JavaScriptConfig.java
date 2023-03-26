package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.sdk.polyglot.EngineDebugOptions;
import com.tracelink.dnp.sdk.polyglot.PolyglotConfig;
import com.tracelink.dnp.sdk.pool.ObjectPoolOptions;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Map;
import java.util.Optional;

public class JavaScriptConfig implements PolyglotConfig {

    private static final long DEFAULT_EXEC_TIMEOUT = 10 * 60 * 1000;    // 10 minutes

    public JavaScriptConfig() {
    }

    /**
     * Get the execution timeout.
     *
     * @param client - Configuration client
     * @return Execution timeout
     */
    @Override
    public long getExecuteTimeout(ConfigurationClient client) {
        return client.getValue("jsExecuteTimeoutMs", DEFAULT_EXEC_TIMEOUT, Long.class);
    }

    /**
     * Get the object pool options from the module config.
     *
     * @param config - Module config
     * @return ObjectPoolOptions
     */
    @Override
    public ObjectPoolOptions getObjectPoolOptions(JsonObject config) {
        return ObjectPoolOptions.fromConfig(config.getJsonObject("jsPoolOptions", new JsonObject()));
    }

    /**
     * Get the debug options.
     *
     * @param client - Configuration client
     * @return Debug options
     */
    @Override
    public EngineDebugOptions getDebugOptions(ConfigurationClient client) {
        return client.getValue("jsContextOptions", new EngineDebugOptions(), EngineDebugOptions.class);
    }

    /**
     * Get the debug options.
     *
     * @param config - Config map
     * @return Debug options
     */
    @Override
    public EngineDebugOptions getDebugOptions(Map<String, Object> config) {
        JsonObject jsonObject = JsonObject.of(config);
        return Optional.ofNullable(jsonObject.getJsonObject("jsContextOptions"))
                .map(EngineDebugOptions::fromConfig)
                .orElse(new EngineDebugOptions());
    }
}
