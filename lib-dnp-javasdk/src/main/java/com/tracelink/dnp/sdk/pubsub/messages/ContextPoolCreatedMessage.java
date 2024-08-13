package com.tracelink.dnp.sdk.pubsub.messages;

import com.google.common.collect.Maps;
import com.tracelink.dnp.common.pubsub.BaseMessage;
import com.tracelink.dnp.sdk.polyglot.ContextPoolType;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.util.Map;

public class ContextPoolCreatedMessage extends BaseMessage {

    static final String NAME_KEY = "name";
    static final String TYPE_KEY = "type";
    static final String CONFIG_KEY = "config";
    static final String DEBUG_KEY = "debug";

    /**
     * Convert JsonObject message data into ContextPoolCreatedMessage.
     *
     * @param data - Message data
     * @return ContextPoolCreatedMessage
     */
    public static ContextPoolCreatedMessage fromData(JsonObject data) {
        return new ContextPoolCreatedMessage(
                data,
                data.getString(NAME_KEY),
                data.getString(TYPE_KEY),
                data.getJsonObject(CONFIG_KEY),
                data.getJsonObject(DEBUG_KEY));
    }

    /**
     * Construct ContextPoolConfigChangeMessage.
     *
     * @param poolName     - Pool name
     * @param poolType     - Pool type
     * @param poolConfig   - Pool configuration
     * @param debugOptions - Debug options
     */
    public ContextPoolCreatedMessage(String poolName,
                                     ContextPoolType poolType,
                                     GenericObjectPoolConfig<?> poolConfig,
                                     Map<String, String> debugOptions) {
        this(null,
                poolName,
                poolType.name(),
                JsonObject.mapFrom(poolConfig).orElse(new JsonObject()),
                JsonObject.mapFrom(debugOptions).orElse(new JsonObject()));
    }

    protected ContextPoolCreatedMessage(JsonObject source,
                                        String poolName,
                                        String poolType,
                                        JsonObject poolConfig,
                                        JsonObject debugOptions) {
        super(source);
        put(NAME_KEY, poolName);
        put(TYPE_KEY, poolType);
        put(CONFIG_KEY, poolConfig);
        put(DEBUG_KEY, debugOptions);
    }

    /**
     * Get the pool name.
     *
     * @return Pool name
     */
    public String getPoolName() {
        return getString(NAME_KEY);
    }

    /**
     * Get the pool type.
     *
     * @return Pool type
     */
    public ContextPoolType getPoolType() {
        return ContextPoolType.valueOf(getString(TYPE_KEY));
    }

    /**
     * Get the pool configuration.
     *
     * @return Pool config
     */
    public GenericObjectPoolConfig<?> getPoolConfig() {
        return Try.ofNullable(getJsonObject(CONFIG_KEY))
                .flatMap(obj -> obj.mapTo(GenericObjectPoolConfig.class))
                .orElse((GenericObjectPoolConfig<?>) null);
    }

    /**
     * Get the debug options.
     *
     * @return Debug options
     */
    public Map<String, String> getDebugOptions() {
        return Try.ofNullable(getJsonObject(DEBUG_KEY))
                .flatMap(obj -> Json.convertValue(obj.getMap(), TypeReferences.MAP_STRING_STRING))
                .orElse(Maps.newHashMap());
    }
}
