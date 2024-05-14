package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.core.json.EncodeException;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyArray;
import org.graalvm.polyglot.proxy.ProxyExecutable;
import org.graalvm.polyglot.proxy.ProxyHashMap;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class TLProxyObject implements ProxyObject, ProxyHashMap {

    private static final String FOREACH = "forEach";
    private final Map<Object, Object> backingMap;
    private final ProxyHashMap hash;

    /**
     * Create a new TLProxyObject from the given map.
     *
     * @param values - Map to use as base for TLProxyObject
     * @return new TLProxyObject
     */
    public static TLProxyObject fromMap(Map<?, ?> values) {
        Map<Object, Object> map = values.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        return new TLProxyObject(map);
    }

    private TLProxyObject(Map<Object, Object> backingMap) {
        this.backingMap = backingMap;
        this.hash = ProxyHashMap.from(backingMap);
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
        if (FOREACH.equals(key)) {
            return (ProxyExecutable) (args) -> {
                if (args.length == 0) {
                    throw new IllegalArgumentException();
                }
                Value callback = args[0];
                backingMap.forEach((bmKey, bmVal) -> callback.execute(bmVal, bmKey, this));
                return null;
            };
        } else {
            return backingMap.get(key);
        }
    }

    @Override
    public Object getMemberKeys() {
        List<Object> keys = backingMap.keySet().stream()
                .filter(Objects::nonNull)
                .map(Object::toString)
                .collect(Collectors.toList());
        keys.add(FOREACH);
        return ProxyArray.fromList(keys);
    }

    @Override
    public boolean hasMember(String key) {
        return backingMap.containsKey(key) || FOREACH.equals(key);
    }

    @Override
    public void putMember(String key, Value value) {
        if (FOREACH.equals(key)) {
            throw new UnsupportedOperationException("Cannot overwrite method " + FOREACH);
        }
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

    @Override
    public long getHashSize() {
        return hash.getHashSize();
    }

    @Override
    public boolean hasHashEntry(Value key) {
        return hash.hasHashEntry(key);
    }

    @Override
    public Object getHashValue(Value key) {
        return hash.getHashValue(key);
    }

    @Override
    public void putHashEntry(Value key, Value value) {
        hash.putHashEntry(key, value);
    }

    @Override
    public boolean removeHashEntry(Value key) {
        return hash.removeHashEntry(key);
    }

    @Override
    public Object getHashEntriesIterator() {
        return hash.getHashEntriesIterator();
    }
}
