package com.tracelink.dnp.sdk.handlers.events.js;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.sdk.annotations.js.JsClass;

import java.util.HashMap;
import java.util.Map;

@JsClass(displayName = "any")
public class JsTLObject extends HashMap<String, Object> implements TLObject {

    public JsTLObject() {
    }

    public JsTLObject(Map<String, Object> map) {
        super(map);
    }

    /**
     * Associates the specified value with the specified key in this map.
     *
     * @param key   - Key with which the specified value is to be associated
     * @param value - Value to be associated with the specified key
     * @return The current instance, for chaining
     */
    public JsTLObject with(String key, Object value) {
        put(key, value);
        return this;
    }
}
