package com.tracelink.dnp.sdk.context.configuration.js;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Collections;
import java.util.List;

public class ConfigurationClientJs {

    private final ConfigurationClient delegate;
    private final JsWrapper jsWrapper;

    public ConfigurationClientJs(ConfigurationClient delegate, JsWrapper jsWrapper) {
        this.delegate = delegate;
        this.jsWrapper = jsWrapper;
    }

    /**
     * Get string configuration value.
     *
     * @param keyPath - The key path
     * @return The value of the specified keyPath if it exists; otherwise empty string
     */
    @HostAccess.Export
    public String getString(String keyPath) {
        return getString(keyPath, StringUtils.EMPTY);
    }

    /**
     * Get string configuration value.
     *
     * @param keyPath      - The key path
     * @param defaultValue - Default value if key path does not exist
     * @return The value of the specified keyPath if it exists; otherwise default value
     */
    @HostAccess.Export
    public String getString(String keyPath, String defaultValue) {
        return delegate.getValue(keyPath, defaultValue, String.class);
    }

    /**
     * Get number configuration value.
     *
     * @param keyPath - The key path
     * @return The value of the specified keyPath if it exists; otherwise 0
     */
    @HostAccess.Export
    public Number getNumber(String keyPath) {
        return getNumber(keyPath, 0L);
    }

    /**
     * Get number configuration value.
     *
     * @param keyPath      - The key path
     * @param defaultValue - Default value if key path does not exist
     * @return The value of the specified keyPath if it exists; otherwise default value
     */
    @HostAccess.Export
    public Number getNumber(String keyPath, Number defaultValue) {
        return delegate.getValue(keyPath, defaultValue, Number.class);
    }

    /**
     * Get boolean configuration value.
     *
     * @param keyPath - The key path
     * @return The value of the specified keyPath if it exists; otherwise false
     */
    @HostAccess.Export
    public Boolean getBoolean(String keyPath) {
        return getBoolean(keyPath, false);
    }

    /**
     * Get boolean configuration value.
     *
     * @param keyPath      - The key path
     * @param defaultValue - Default value if key path does not exist
     * @return The value of the specified keyPath if it exists; otherwise default value
     */
    @HostAccess.Export
    public Boolean getBoolean(String keyPath, Boolean defaultValue) {
        return delegate.getValue(keyPath, defaultValue, Boolean.class);
    }

    /**
     * Get object configuration value.
     *
     * @param keyPath - The key path
     * @return The value of the specified keyPath if it exists; otherwise null
     */
    @HostAccess.Export
    public Value getObject(String keyPath) {
        return getObject(keyPath, null);
    }

    /**
     * Get object configuration value.
     *
     * @param keyPath      - The key path
     * @param defaultValue - Default value if key path does not exist
     * @return The value of the specified keyPath if it exists; otherwise default value
     */
    @HostAccess.Export
    public Value getObject(String keyPath, Value defaultValue) {
        Object value = delegate.getValue(keyPath, Object.class);
        if (value != null) {
            return jsWrapper.wrapForJavaScript(value, true);
        } else {
            return defaultValue;
        }
    }

    /**
     * Get list configuration value.
     *
     * @param keyPath - The key path
     * @return The value of the specified keyPath if it exists; otherwise empty list
     */
    @HostAccess.Export
    public Value getArray(String keyPath) {
        List<Object> values = delegate.getListValues(keyPath, Collections.emptyList(), Object.class);
        return jsWrapper.wrapForJavaScript(values, true);
    }

    /**
     * Get list configuration value.
     *
     * @param keyPath      - The key path
     * @param defaultValue - Default value if key path does not exist
     * @return The value of the specified keyPath if it exists; otherwise default value
     */
    @HostAccess.Export
    public Value getArray(String keyPath, Value defaultValue) {
        List<Object> values = delegate.getListValues(keyPath, null, Object.class);
        if (values != null) {
            return jsWrapper.wrapForJavaScript(values, true);
        } else {
            return defaultValue;
        }
    }
}
