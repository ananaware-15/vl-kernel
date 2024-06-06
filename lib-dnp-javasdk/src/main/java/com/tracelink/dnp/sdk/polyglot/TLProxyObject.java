package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.core.json.EncodeException;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyArray;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.Map;

public class TLProxyObject implements ProxyObject {

    private final Map<String, Object> backingMap;

    /**
     * Create a new TLProxyObject from the given map.
     *
     * @param values - Map to use as base for TLProxyObject
     * @return new TLProxyObject
     */
    public static TLProxyObject fromMap(Map<String, Object> values) {
        return new TLProxyObject(values);
    }

    private TLProxyObject(Map<String, Object> backingMap) {
        this.backingMap = backingMap;
    }

    /**
     * Convert to a JsonObject.  Used by the unit tests.
     *
     * @return JsonObject
     */
    public JsonObject asJsonObject() {
        return JsonObject.mapFrom(backingMap)
                .orElseThrow(ex -> new EncodeException("Failed to convert to JsonObject", ex));
    }

    @Override
    public Object getMember(String key) {
        return backingMap.get(key);
    }

    @Override
    public Object getMemberKeys() {
        return ProxyArray.fromArray(backingMap.keySet().toArray());
    }

    @Override
    public boolean hasMember(String key) {
        return backingMap.containsKey(key);
    }

    @Override
    public void putMember(String key, Value value) {
        backingMap.put(key, value.isHostObject() ? value.asHostObject() : value);
    }

    @Override
    public boolean removeMember(String key) {
        if (backingMap.containsKey(key)) {
            backingMap.remove(key);
            return true;
        } else {
            return false;
        }
    }

    @Override
    public String toString() {
        return backingMap.toString();
    }
}
