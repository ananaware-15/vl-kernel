package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.models.ProxyEvent;

import java.util.List;

public class HandlersInformation {
    private List<EventHandler> eventHandlers = Lists.newArrayList();
    private List<ProxyEvent> proxyEventHandlers = Lists.newArrayList();
    private List<MessageHandler> messageHandlers = Lists.newArrayList();
    private List<ConditionEventHandlerInfo> conditionEventHandlers = Lists.newArrayList();
    private List<TransitionEventHandlerInfo> transitionEventHandlers = Lists.newArrayList();

    public HandlersInformation() {
    }

    public List<EventHandler> getEventHandlers() {
        return eventHandlers;
    }

    public void setEventHandlers(List<EventHandler> eventHandlers) {
        this.eventHandlers = eventHandlers;
    }

    public List<ProxyEvent> getProxyEventHandlers() {
        return proxyEventHandlers;
    }

    public void setProxyEventHandlers(List<ProxyEvent> proxyEventHandlers) {
        this.proxyEventHandlers = proxyEventHandlers;
    }

    public List<MessageHandler> getMessageHandlers() {
        return messageHandlers;
    }

    public void setMessageHandlers(List<MessageHandler> messageHandlers) {
        this.messageHandlers = messageHandlers;
    }

    public List<ConditionEventHandlerInfo> getConditionEventHandlers() {
        return conditionEventHandlers;
    }

    public void setConditionEventHandlers(
            List<ConditionEventHandlerInfo> conditionEventHandlers) {
        this.conditionEventHandlers = conditionEventHandlers;
    }

    public List<TransitionEventHandlerInfo> getTransitionEventHandlers() {
        return transitionEventHandlers;
    }

    public void setTransitionEventHandlers(
            List<TransitionEventHandlerInfo> transitionEventHandlers) {
        this.transitionEventHandlers = transitionEventHandlers;
    }
}