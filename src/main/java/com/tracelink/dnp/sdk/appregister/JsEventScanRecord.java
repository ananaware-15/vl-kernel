package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.EventHandler;
import com.tracelink.dnp.utils.parser.Json;

public class JsEventScanRecord implements JsScanRecord<EventHandler> {
    private final EventHandler eventHandlerInfo;

    JsEventScanRecord(EventHandler eventHandlerInfo) {
        this.eventHandlerInfo = eventHandlerInfo;
    }

    public EventHandler getHandlerInfo() {
        return eventHandlerInfo;
    }

    @Override
    public String toString() {
        return Json.encode(eventHandlerInfo).orElse("{}");
    }

    @SuppressWarnings("EqualsWhichDoesntCheckParameterClass")
    @Override
    public boolean equals(Object other) {
        return isEqual(other);
    }

    @Override
    public int hashCode() {
        return getHashCode();
    }
}
