package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.DnpJsYml;

public class JsEventScanRecord implements JsScanRecord {

    private final DnpJsYml.JsHandlerInfo handlerInfo;

    JsEventScanRecord(DnpJsYml.JsHandlerInfo handlerInfo) {
        this.handlerInfo = handlerInfo;
    }

    public DnpJsYml.JsHandlerInfo getHandlerInfo() {
        return handlerInfo;
    }
}
