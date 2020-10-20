package com.tracelink.dnp.sdk.models.js;


import com.google.common.collect.Lists;

import java.util.List;

public class HandlerInformation {
    private List<EventHandlers> eventHandlers = Lists.newArrayList();
    private List<MessageHandlers> messageHandlers = Lists.newArrayList();

    public HandlerInformation() {
    }

    public List<EventHandlers> getEventHandlers() {
        return eventHandlers;
    }

    public void setEventHandlers(List<EventHandlers> eventHandlers) {
        this.eventHandlers = eventHandlers;
    }

    public List<MessageHandlers> getMessageHandlers() {
        return messageHandlers;
    }

    public void setMessageHandlers(List<MessageHandlers> messageHandlers) {
        this.messageHandlers = messageHandlers;
    }
}