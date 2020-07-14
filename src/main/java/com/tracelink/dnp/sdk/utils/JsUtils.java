package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyObject;

import java.util.Map;

public class JsUtils {

    /**
     * Wrap a native Java object for access in JavaScript.
     *
     * @param object - Java object to access
     * @return Value for JavaScript
     */
    public static Value wrapObjectForJavaScript(Object object) {
        return Try.ofNullable(object)
                .flatMap(obj -> Json.convertValue(obj, TypeReferences.MAP_STRING_OBJECT))
                .flatMap(JsUtils::wrapMap)
                .orElse(Value.asValue(object));
    }

    /**
     * Wrap a native object that had been JSON serialized for access in JavaScript.
     *
     * @param json - JSON serialize object
     * @return Value for JavaScript
     */
    public static Value wrapObjectForJavaScript(String json) {
        return Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT)
                .flatMap(JsUtils::wrapMap)
                .orElse(Value.asValue(json));
    }

    private static Try<Value> wrapMap(Map<String, Object> map) {
        return Try.ofNullable(map)
                .map(ProxyObject::fromMap)
                .map(Value::asValue);
    }
}
