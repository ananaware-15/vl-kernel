package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import org.graalvm.polyglot.Value;

import java.util.Map;

public class JsonObjectCacheEntry extends CacheEntry<String> {

    private final Map<String, Object> mapValue;
    private final PolyglotInterop interop;

    JsonObjectCacheEntry(TLJsonObject value, PolyglotInterop interop) {
        super(value.toString());
        this.mapValue = value.getMap();
        this.interop = interop;
    }

    @Override
    public Value getValue() {
        return interop.toGuestObject(mapValue);
    }
}
