package com.tracelink.dnp.sdk.context.configuration;

import com.tracelink.dnp.api.annotation.TLConfiguration;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;

public class ConfigurationClientImpl implements ConfigurationClient {

    private final JsonObject config;

    public ConfigurationClientImpl(JsonObject config) {
        this.config = config;
    }

    /**
     * Get the underlying configuration as a Map.
     *
     * @return The underlying configuration as a Map
     */
    public Map<String, Object> getConfigMap() {
        return config.getMap();
    }

    @Override
    public <T> T getValue(String keyPath, T defaultValue, Class<T> outputClass) {
        return Optional.ofNullable(config.at(keyPath, outputClass)).orElse(defaultValue);
    }

    @Override
    public <T> List<T> getListValues(String keyPath, List<T> defaultValue, Class<T> outputClass) {
        return Optional.ofNullable(config.listAt(keyPath, outputClass)).orElse(defaultValue);
    }

    @Override
    public <T> Try<T> tryMapTo(Class<T> configClass) {
        return Try.ofNullable(configClass)
                .mapException(ex -> new IllegalArgumentException("configClass required"))
                .filter(clazz -> clazz.isAnnotationPresent(TLConfiguration.class))
                .mapException(ex -> ex instanceof NoSuchElementException
                        ? new IllegalArgumentException("configClass must be annotated with @TLConfiguration")
                        : ex)
                .flatMap(clazz -> Json.IMPL.decodeValueRelaxed(config.toString(), clazz));
    }
}
