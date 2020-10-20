package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.EventHandler;

public class JsEventScanRecord implements JsScanRecord {

    private final EventHandler handlerInfo;

    JsEventScanRecord(EventHandler handlerInfo) {
        this.handlerInfo = handlerInfo;
    }

    public EventHandler getHandlerInfo() {
        return handlerInfo;
    }
}
