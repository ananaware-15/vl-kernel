package com.tracelink.dnp.sdk.context.configuration.js;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

public class ConfigurationClientJs {

    private final ConfigurationClient delegate;

    public ConfigurationClientJs(ConfigurationClient delegate) {
        this.delegate = delegate;
    }

    /**
     * Get string configuration value.
     *
     * @param keyPath - The key path
     * @return The value of the specified keyPath if it exists; otherwise empty string
     */
    @HostAccess.Export
    public String getString(String keyPath) {
        return getString(keyPath, "");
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
            return JsUtils.wrapAnyObjectForJavaScript(value);
        } else {
            return defaultValue;
        }
    }
}
