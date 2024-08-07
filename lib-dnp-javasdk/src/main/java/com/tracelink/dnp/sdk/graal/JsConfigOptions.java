package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.collections4.MapUtils;

import java.util.Map;

public class JsConfigOptions {
    private static final String CONTEXT_OPTIONS = "jsContextOptions";
    private final Map<String, Object> configMap;

    public JsConfigOptions(Map<String, Object> configMap) {
        this.configMap = configMap;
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
}
