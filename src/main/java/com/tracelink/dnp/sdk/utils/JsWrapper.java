package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.lang3.ObjectUtils;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyArray;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class JsWrapper {

    private final Map<String, Value> functionMap = Maps.newConcurrentMap();
    private GraalContext context;

    /**
     * Initialize the wrapper with a Graal context.
     *
     * @param context - Graal context
     * @return Reference to the current object, for chaining
     */
    public JsWrapper init(GraalContext context) {
        this.context = context;
        return this;
    }

    /**
     * Initialize the wrapper with a Graal context.
     *
     * @param contextRef - Graal context reference
     * @return Reference to the current object, for chaining
     */
    public JsWrapper init(ReferencedObject<GraalContext> contextRef) {
        return init(contextRef.data());
    }

    /**
     * Wrap a native Java object for access in JavaScript.
     *
     * @param object - Java object to access
     * @return Value for JavaScript
     */
    public Value wrapForJavaScript(Object object) {
        return wrapForJavaScript(object, false);
    }

    /**
     * Wrap a native Java object for access in JavaScript.
     *
     * @param object            - Java object to access
     * @param serializeElements - If object is a list, true to serialize each element
     * @return Value for JavaScript
     */
    @SuppressWarnings("unchecked")
    public Value wrapForJavaScript(Object object, boolean serializeElements) {
        if (object instanceof String) {
            return wrapJsonForJavaScript((String) object);
        } else if (object instanceof List) {
            return wrapListForJavaScript((List<Object>) object, serializeElements);
        }

        return wrapPojoForJavaScript(object);
    }

    /**
     * Wrap a native Java object for access in JavaScript.
     *
     * @param object - Java object to access
     * @return Value for JavaScript
     */
    public Value wrapPojoForJavaScript(Object object) {
        return Try.ofNullable(object)
                .flatMap(obj -> Json.convertValue(obj, TypeReferences.MAP_STRING_OBJECT))
                .map(this::wrapObject)
                .map(Value::asValue)
                .orElse(Value.asValue(object));
    }

    /**
     * Wrap a native object that had been JSON serialized for access in JavaScript.
     *
     * @param json - JSON serialize object
     * @return Value for JavaScript
     */
    public Value wrapJsonForJavaScript(String json) {
        return Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT)
                .map(this::wrapObject)
                .map(Value::asValue)
                .orElse(Value.asValue(json));
    }

    /**
     * Wrap a native Java list for access in JavaScript.
     *
     * @param list              - Java list to access
     * @param serializeElements - Serialize the elements in the list before wrapping
     * @return Value for JavaScript
     */
    @SuppressWarnings("unchecked")
    public Value wrapListForJavaScript(List<?> list, boolean serializeElements) {
        Try<List<Object>> serializedList = serializeElements
                ? Json.convertValue(list, TypeReferences.LIST_OBJECT) // The convert turns any POJOs in the list to Maps
                : Try.ofNullable((List<Object>) list);

        return serializedList
                .map(this::wrapObject)
                .map(Value::asValue)
                .orElse(Value.asValue(list));
    }

    @SuppressWarnings("unchecked")
    private Object wrapObject(Object object) {
        if (object instanceof Map) {
            Map<String, Object> map = (Map<String, Object>) object;
            map = map.entrySet()
                    .stream()
                    .filter(entry -> ObjectUtils.allNotNull(entry.getKey(), entry.getValue()))
                    .map(entry -> new AbstractMap.SimpleEntry<>(entry.getKey(), wrapObject(entry.getValue())))
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

            return wrapMap(map);
        } else if (object instanceof List) {
            List<Object> list = (List<Object>) object;
            list = list.stream().filter(Objects::nonNull).map(this::wrapObject).collect(Collectors.toList());
            return wrapList(list);
        } else if (object instanceof Float) {
            // graal converts a float to a double before passing it to Javascript.
            // the problem is that when it does that it adds extra precision numbers.
            // so in order to pass the original value we get the string out of a float and then convert it to a double.
            return Double.valueOf(object.toString());
        } else {
            return object;
        }
    }

    private Value wrapMap(Map<String, Object> map) {
        return Value.asValue(ProxyObject.fromMap(map));
    }

    private Value wrapList(List<Object> list) {
        Value toArrayFunction = functionMap.computeIfAbsent("_toArray",
                mem -> context.getBindings(JsUtils.LANG).getMember(mem));

        return toArrayFunction.execute(ProxyArray.fromList(list));
    }
}
