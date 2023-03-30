package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.Value;

public class JsonObjectCacheEntry extends CacheEntry<String> {

    private final PolyglotInterop interop;

    JsonObjectCacheEntry(JsonObject value, PolyglotInterop interop) {
        super(value.toString());
        this.interop = interop;
    }

    @Override
    public Value getValue() {
        return interop.toGuestObject(new JsonObject(super.getValue().toString()).getMap());
    }
}
