package com.tracelink.dnp.sdk.polyglot;

import io.vertx.core.json.Json;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyArray;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.Map;

public class TLProxyObject implements ProxyObject {

    private final Map<String, Object> values;

    public TLProxyObject(Map<String, Object> values) {
        this.values = values;
    }

    @Override
    public Object getMember(String key) {
        return values.get(key);
    }

    @Override
    public Object getMemberKeys() {
        return new ProxyArray() {
            private final Object[] keys = values.keySet().toArray();

            public void set(long index, Value value) {
                throw new UnsupportedOperationException();
            }

            public long getSize() {
                return keys.length;
            }

            public Object get(long index) {
                if (index < 0 || index > Integer.MAX_VALUE) {
                    throw new ArrayIndexOutOfBoundsException();
                }
                return keys[(int) index];
            }
        };
    }

    @Override
    public boolean hasMember(String key) {
        return values.containsKey(key);
    }

    @Override
    public void putMember(String key, Value value) {
        values.put(key, value.isHostObject() ? value.asHostObject() : value);
    }

    @Override
    public boolean removeMember(String key) {
        if (values.containsKey(key)) {
            values.remove(key);
            return true;
        } else {
            return false;
        }
    }

    @Override
    public String toString() {
        return Json.encode(values);
    }
}
