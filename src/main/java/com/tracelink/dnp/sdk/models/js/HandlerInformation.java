package com.tracelink.dnp.sdk.models.js;


import com.google.common.collect.Lists;

import java.util.List;

public class HandlerInformation {
    private List<JsEventHandlerInfo> eventHandlers = Lists.newArrayList();
    private List<JsMessageHandlerInfo> messageHandlers = Lists.newArrayList();

    public HandlerInformation() {
    }

    public List<JsEventHandlerInfo> getEventHandlers() {
        return eventHandlers;
    }

    public void setEventHandlers(List<JsEventHandlerInfo> eventHandlers) {
        this.eventHandlers = eventHandlers;
    }

    public List<JsMessageHandlerInfo> getMessageHandlers() {
        return messageHandlers;
    }

    public void setMessageHandlers(List<JsMessageHandlerInfo> messageHandlers) {
        this.messageHandlers = messageHandlers;
    }
}