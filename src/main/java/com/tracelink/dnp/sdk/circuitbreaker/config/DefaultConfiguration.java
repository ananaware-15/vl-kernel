package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.lang3.StringUtils;

public class DefaultConfiguration {
    private static final String RESOURCE_NAME = "/default-circuit-breaker-config.json";
    private static final String BASE_CONFIG = "base";
    private static final String HANDLER_CONFIG = "handler";
    private static final DefaultConfiguration INSTANCE = new DefaultConfiguration();
    private final JsonObject baseConfig;

    private DefaultConfiguration() {
        this.baseConfig = Try.of(() -> ResourceUtils.loadResource(RESOURCE_NAME, DefaultConfiguration.class))
                .filter(StringUtils::isNotEmpty)
                .flatMap(JsonObject::fromJson)
                .orElse(new JsonObject());
    }

    /**
     * Get the base configuration that is common for all circuit breakers.
     *
     * @return Configuration
     */
    public static JsonObject getBaseConfig() {
        return getConfig(BASE_CONFIG).copy();
    }

    /**
     * Get the default circuit breaker configuration for the given resource type.
     *
     * @param circuitBreakerType - Resource type
     * @return Configuration
     */
    public static JsonObject getResourceConfig(ResourceCircuitBreakerType circuitBreakerType) {
        String resourceKey = circuitBreakerType.name().toLowerCase();
        return getBaseConfig().mergeIn(getConfig(resourceKey)).copy();
    }

    /**
     * Get the default circuit breaker configuration for handlers.
     *
     * @return Configuration
     */
    public static JsonObject getHandlerConfig() {
        return getBaseConfig().mergeIn(getConfig(HANDLER_CONFIG)).copy();
    }

    private static JsonObject getConfig(String key) {
        return INSTANCE.baseConfig.getJsonObject(key, new JsonObject());
    }
}
