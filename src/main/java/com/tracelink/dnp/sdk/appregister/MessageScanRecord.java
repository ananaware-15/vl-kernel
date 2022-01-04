package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.utils.parser.Json;

public class MessageScanRecord implements HandlerScanRecord<MessageHandler> {
    private final MessageHandler messageHandlerInfo;

    public MessageScanRecord(MessageHandler messageHandlerInfo) {
        this.messageHandlerInfo = messageHandlerInfo;
    }

    public MessageHandler getHandlerInfo() {
        return messageHandlerInfo;
    }

    @Override
    public String toString() {
        return Json.encode(messageHandlerInfo).orElse("{}");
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
