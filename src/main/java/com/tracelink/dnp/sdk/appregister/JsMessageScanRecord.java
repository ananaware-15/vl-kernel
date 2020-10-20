package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.MessageHandlers;

public class JsMessageScanRecord implements JsScanRecord {
    private final MessageHandlers messageHandlerInfo;

    public JsMessageScanRecord(MessageHandlers messageHandlerInfo) {
        this.messageHandlerInfo = messageHandlerInfo;
    }

    public MessageHandlers getMessageHandlerInfo() {
        return messageHandlerInfo;
    }
}
