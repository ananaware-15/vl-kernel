package com.tracelink.dnp.sdk.context.configuration.js;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsAny;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Collections;
import java.util.List;
import java.util.Map;

@JsClass(displayName = "ConfigurationClient", description = "Provides access to the application module configuration")
public class ConfigurationClientJs {

    private final ConfigurationClient delegate;
    private final PolyglotInterop interop;

    public ConfigurationClientJs(ConfigurationClient delegate, PolyglotInterop interop) {
        this.delegate = delegate;
        this.interop = interop;
    }

    /**
     * Get the underlying configuration as a Map.
     *
     * @return The underlying configuration as a Map
     */
    public Map<String, Object> getConfigMap() {
        return ((ConfigurationClientImpl) delegate).getConfigMap();
    }

    /**
     * Get string configuration value.
     *
     * @param keyPath - The key path
     * @return The value of the specified keyPath if it exists; otherwise empty string
     */
    @JsFunction(description = "Get string configuration value",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "keyPath",
                            description = "The key path")
            },
            returnType = @JsReturnType(type = String.class,
                    description = "The value of the specified keyPath if it exists; otherwise empty string"))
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
    @JsFunction(description = "Get string configuration value",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "keyPath",
                            description = "The key path"),
                    @JsParameter(type = String.class,
                            name = "defaultValue",
                            description = "Default value if key path does not exist")
            },
            returnType = @JsReturnType(type = String.class,
                    description = "The value of the specified keyPath if it exists; otherwise default value"))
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
    @JsFunction(description = "Get number configuration value",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "keyPath",
                            description = "The key path")
            },
            returnType = @JsReturnType(type = Number.class,
                    description = "The value of the specified keyPath if it exists; otherwise 0"))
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
    @JsFunction(description = "Get number configuration value",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "keyPath",
                            description = "The key path"),
                    @JsParameter(type = Number.class,
                            name = "defaultValue",
                            description = "Default value if key path does not exist")
            },
            returnType = @JsReturnType(type = String.class,
                    description = "The value of the specified keyPath if it exists; otherwise default value"))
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
    @JsFunction(description = "Get boolean configuration value",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "keyPath",
                            description = "The key path")
            },
            returnType = @JsReturnType(type = Boolean.class,
                    description = "The value of the specified keyPath if it exists; otherwise false"))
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
    @JsFunction(description = "Get boolean configuration value",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "keyPath",
                            description = "The key path"),
                    @JsParameter(type = Boolean.class,
                            name = "defaultValue",
                            description = "Default value if key path does not exist")
            },
            returnType = @JsReturnType(type = Boolean.class,
                    description = "The value of the specified keyPath if it exists; otherwise default value"))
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
    @JsFunction(description = "Get object configuration value",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "keyPath",
                            description = "The key path")
            },
            returnType = @JsReturnType(type = GenericTLObject.class,
                    description = "The value of the specified keyPath if it exists; otherwise null"))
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
    @JsFunction(description = "Get object configuration value",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "keyPath",
                            description = "The key path"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "defaultValue",
                            description = "Default value if key path does not exist")
            },
            returnType = @JsReturnType(type = GenericTLObject.class,
                    description = "The value of the specified keyPath if it exists; otherwise default value"))
    @HostAccess.Export
    public Value getObject(String keyPath, Value defaultValue) {
        Object value = delegate.getValue(keyPath, Object.class);
        if (value != null) {
            return interop.toGuestObject(value);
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
    @JsFunction(description = "Get array configuration value",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "keyPath",
                            description = "The key path")
            },
            returnType = @JsReturnType(type = JsAny.class,
                    isArray = true,
                    description = "The value of the specified keyPath if it exists; otherwise empty array"))
    @HostAccess.Export
    public Value getArray(String keyPath) {
        List<Object> values = delegate.getListValues(keyPath, Collections.emptyList(), Object.class);
        return interop.toGuestObject(values);
    }

    /**
     * Get list configuration value.
     *
     * @param keyPath      - The key path
     * @param defaultValue - Default value if key path does not exist
     * @return The value of the specified keyPath if it exists; otherwise default value
     */
    @JsFunction(description = "Get array configuration value",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "keyPath",
                            description = "The key path"),
                    @JsParameter(type = JsAny.class,
                            isArray = true,
                            name = "defaultValue",
                            description = "Default value if key path does not exist")
            },
            returnType = @JsReturnType(type = JsAny.class,
                    isArray = true,
                    description = "The value of the specified keyPath if it exists; otherwise default value"))
    @HostAccess.Export
    public Value getArray(String keyPath, Value defaultValue) {
        List<Object> values = delegate.getListValues(keyPath, null, Object.class);
        if (values != null) {
            return interop.toGuestObject(values);
        } else {
            return defaultValue;
        }
    }
}
