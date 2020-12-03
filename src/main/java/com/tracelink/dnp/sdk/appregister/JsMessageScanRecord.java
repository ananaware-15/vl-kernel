package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.MessageHandler;

public class JsMessageScanRecord implements JsScanRecord {
    private final MessageHandler messageHandlerInfo;

    public JsMessageScanRecord(MessageHandler messageHandlerInfo) {
        this.messageHandlerInfo = messageHandlerInfo;
    }

    public MessageHandler getMessageHandlerInfo() {
        return messageHandlerInfo;
    }
}
