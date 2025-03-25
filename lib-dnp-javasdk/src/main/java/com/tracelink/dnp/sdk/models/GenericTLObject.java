package com.tracelink.dnp.sdk.models;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;

import java.util.LinkedHashMap;
import java.util.Map;

@JsClass(displayName = "object")
public class GenericTLObject extends LinkedHashMap<String, Object> implements TLObject {

    public GenericTLObject() {
    }

    public GenericTLObject(Map<String, Object> map) {
        super(map);
    }

    /**
     * Associates the specified value with the specified key in this map.
     *
     * @param key   - Key with which the specified value is to be associated
     * @param value - Value to be associated with the specified key
     * @return The current instance, for chaining
     */
    public GenericTLObject with(String key, Object value) {
        put(key, value);
        return this;
    }
}
