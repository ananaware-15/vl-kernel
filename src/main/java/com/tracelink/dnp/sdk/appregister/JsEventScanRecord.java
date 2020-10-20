package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.JsEventHandlerInfo;

public class JsEventScanRecord implements JsScanRecord {

    private final JsEventHandlerInfo handlerInfo;

    JsEventScanRecord(JsEventHandlerInfo handlerInfo) {
        this.handlerInfo = handlerInfo;
    }

    public JsEventHandlerInfo getHandlerInfo() {
        return handlerInfo;
    }
}
