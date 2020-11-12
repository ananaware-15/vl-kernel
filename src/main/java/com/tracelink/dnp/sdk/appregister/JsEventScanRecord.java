package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.EventHandler;

public class JsEventScanRecord implements JsScanRecord {

    private final EventHandler eventHandlerInfo;

    JsEventScanRecord(EventHandler eventHandlerInfo) {
        this.eventHandlerInfo = eventHandlerInfo;
    }

    public EventHandler getEventHandlerInfo() {
        return eventHandlerInfo;
    }
}
