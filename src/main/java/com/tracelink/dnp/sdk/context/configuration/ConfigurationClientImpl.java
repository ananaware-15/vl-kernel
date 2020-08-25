package com.tracelink.dnp.sdk.context.configuration;

import com.tracelink.dnp.api.annotation.TLConfiguration;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.List;
import java.util.Optional;

public class ConfigurationClientImpl implements ConfigurationClient {

    private final JsonObject config;

    public ConfigurationClientImpl(JsonObject config) {
        this.config = config;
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
    public <T> T mapTo(Class<T> configClass) {
        return Try.ofNullable(configClass)
                .filter(clazz -> clazz.isAnnotationPresent(TLConfiguration.class))
                .flatMap(clazz -> Json.IMPL.convertValueRelaxed(config.getMap(), clazz))
                .getOrElseGet(ex -> null);
    }
}
