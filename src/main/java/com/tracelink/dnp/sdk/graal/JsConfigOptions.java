package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.collections4.MapUtils;

import java.util.Map;

public class JsConfigOptions {
    private static final String CONTEXT_OPTIONS = "jsContextOptions";
    private static final String POOL_OPTIONS = "jsPoolOptions";
    private static final String ENABLE_HOT_RELOAD = "enableHotReload";
    private static final String JS_EXEC_TIMEOUT = "jsExecuteTimeoutMs";
    private static final long DEFAULT_EXEC_TIMEOUT = 10 * 60 * 1000;    // 10 minutes
    private final Map<String, Object> configMap;

    public JsConfigOptions(Map<String, Object> configMap) {
        this.configMap = configMap;
    }

    /**
     * Determine if hot reload is enabled.
     *
     * @return True if hot reload is enabled; false otherwise
     */
    public boolean isEnableHotReload() {
        return MapUtils.getBoolean(configMap, ENABLE_HOT_RELOAD, false);
    }

    /**
     * Get the execution timeout.
     *
     * @return Execution timeout in milliseconds
     */
    public long getExecuteTimeoutMs() {
        return MapUtils.getLong(configMap, JS_EXEC_TIMEOUT, DEFAULT_EXEC_TIMEOUT);
    }

    /**
     * Get the JS context options.
     *
     * @return JsContextOptions
     */
    @SuppressWarnings("unchecked")
    public JsContextOptions getContextOptions() {
        return Try.ofNullable(configMap.get(CONTEXT_OPTIONS))
                .map(obj -> {
                    if (obj instanceof Map) {
                        return (Map<String, Object>) obj;
                    } else if (obj instanceof JsonObject) {
                        return ((JsonObject) obj).getMap();
                    } else {
                        throw new IllegalArgumentException();
                    }
                })
                .filter(MapUtils::isNotEmpty)
                .map(JsContextOptions::fromMap)
                .getOrElseGet(ex -> new JsContextOptions());
    }

    /**
     * Get the JS pool options.
     *
     * @return JsPoolOptions
     */
    @SuppressWarnings("unchecked")
    public JsPoolOptions getPoolOptions() {
        return Try.ofNullable(configMap.get(POOL_OPTIONS))
                .map(obj -> {
                    if (obj instanceof Map) {
                        return (Map<String, Object>) obj;
                    } else if (obj instanceof JsonObject) {
                        return ((JsonObject) obj).getMap();
                    } else {
                        throw new IllegalArgumentException();
                    }
                })
                .filter(MapUtils::isNotEmpty)
                .map(JsPoolOptions::fromMap)
                .getOrElseGet(ex -> new JsPoolOptions());
    }
}
