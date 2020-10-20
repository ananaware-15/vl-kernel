package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.EventHandlers;

public class JsEventScanRecord implements JsScanRecord {

    private final EventHandlers handlerInfo;

    JsEventScanRecord(EventHandlers handlerInfo) {
        this.handlerInfo = handlerInfo;
    }

    public EventHandlers getHandlerInfo() {
        return handlerInfo;
    }
}
