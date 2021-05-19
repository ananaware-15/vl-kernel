package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.MessageHandler;
import com.tracelink.dnp.utils.parser.Json;

public class JsMessageScanRecord implements JsScanRecord {
    private final MessageHandler messageHandlerInfo;

    public JsMessageScanRecord(MessageHandler messageHandlerInfo) {
        this.messageHandlerInfo = messageHandlerInfo;
    }

    public MessageHandler getMessageHandlerInfo() {
        return messageHandlerInfo;
    }

    @Override
    public String toString() {
        return Json.encode(messageHandlerInfo).orElse("{}");
    }
}
