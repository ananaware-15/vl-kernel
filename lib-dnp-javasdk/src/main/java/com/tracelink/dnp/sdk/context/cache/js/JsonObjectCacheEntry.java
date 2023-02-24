package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.sdk.utils.JsWrapper;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.Value;

public class JsonObjectCacheEntry extends CacheEntry<String> {

    private final JsWrapper jsWrapper;

    JsonObjectCacheEntry(JsonObject value, JsWrapper jsWrapper) {
        super(value.toString());
        this.jsWrapper = jsWrapper;
    }

    @Override
    public Value getValue() {
        return jsWrapper.wrapForJavaScript(new JsonObject(super.getValue().toString()).getMap());
    }
}
