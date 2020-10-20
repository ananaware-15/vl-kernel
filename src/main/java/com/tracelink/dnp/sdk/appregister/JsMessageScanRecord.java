package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.JsMessageHandlerInfo;

public class JsMessageScanRecord implements JsScanRecord {
    private final JsMessageHandlerInfo messageHandlerInfo;

    public JsMessageScanRecord(JsMessageHandlerInfo messageHandlerInfo) {
        this.messageHandlerInfo = messageHandlerInfo;
    }

    public JsMessageHandlerInfo getMessageHandlerInfo() {
        return messageHandlerInfo;
    }
}
