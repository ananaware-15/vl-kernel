package com.tracelink.dnp.sdk.polyglot;

import com.oracle.truffle.api.strings.TruffleString;
import io.vertx.core.json.Json;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyArray;
import org.graalvm.polyglot.proxy.ProxyHashMap;
import org.graalvm.polyglot.proxy.ProxyIterator;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.AbstractMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;

public class TLProxyObject implements ProxyObject, ProxyHashMap {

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

    @Override
    public long getHashSize() {
        return values.size();
    }

    @Override
    public boolean hasHashEntry(Value key) {
        return values.containsKey(key.asString());
    }

    @Override
    public Object getHashValue(Value key) {
        return values.get(key.asString());
    }

    @Override
    public void putHashEntry(Value key, Value value) {
        values.put(key.asString(), value.isHostObject() ? value.asHostObject() : value);
    }

    @Override
    public boolean removeHashEntry(Value key) {
        String theKey = key.asString();
        if (values.containsKey(theKey)) {
            values.remove(theKey);
            return true;
        } else {
            return false;
        }
    }

    @Override
    public Object getHashEntriesIterator() {
        Iterator<Map.Entry<String, Object>> entryIterator = values.entrySet().iterator();
        return new ProxyIterator() {
            @Override
            public boolean hasNext() {
                return entryIterator.hasNext();
            }

            @Override
            public Object getNext() throws NoSuchElementException, UnsupportedOperationException {
                return new ProxyEntryImpl(entryIterator.next());
            }
        };
    }

    private class ProxyEntryImpl implements ProxyArray {

        private final Map.Entry<Object, Object> mapEntry;

        ProxyEntryImpl(Map.Entry<String, Object> mapEntry) {
            this.mapEntry = new AbstractMap.SimpleEntry<>(
                    TruffleString.fromJavaStringUncached(mapEntry.getKey(), TruffleString.Encoding.UTF_8),
                    mapEntry.getValue());
        }

        @Override
        public Object get(long index) {
            if (index == 0L) {
                return mapEntry.getKey();
            } else if (index == 1L) {
                return mapEntry.getValue();
            } else {
                throw new ArrayIndexOutOfBoundsException();
            }
        }

        @Override
        public void set(long index, Value value) {
            if (index == 0L) {
                throw new UnsupportedOperationException();
            } else if (index == 1L) {
                TLProxyObject.this.values.put(mapEntry.getKey().toString(),
                        value.isHostObject() ? value.asHostObject() : value);
            } else {
                throw new ArrayIndexOutOfBoundsException();
            }
        }

        @Override
        public long getSize() {
            return 2;
        }
    }
}
