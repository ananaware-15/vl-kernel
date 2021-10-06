package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.collections4.MapUtils;

import java.util.Map;

public class JsConfigOptions {
    private static final String CONTEXT_OPTIONS = "jsContextOptions";
    private static final String POOL_OPTIONS = "jsPoolOptions";
    private static final String ENABLE_HOT_RELOAD = "enableHotReload";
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
     * Get the JS context options.
     *
     * @return JsContextOptions
     */
    public JsContextOptions getContextOptions() {
        return Try.ofNullable(MapUtils.getMap(configMap, CONTEXT_OPTIONS))
                .filter(MapUtils::isNotEmpty)
                .map(JsContextOptions::fromMap)
                .getOrElseGet(ex -> new JsContextOptions());
    }

    /**
     * Get the JS pool options.
     *
     * @return JsPoolOptions
     */
    public JsPoolOptions getPoolOptions() {
        return Try.ofNullable(MapUtils.getMap(configMap, POOL_OPTIONS))
                .filter(MapUtils::isNotEmpty)
                .map(JsPoolOptions::fromMap)
                .getOrElseGet(ex -> new JsPoolOptions());
    }
}
