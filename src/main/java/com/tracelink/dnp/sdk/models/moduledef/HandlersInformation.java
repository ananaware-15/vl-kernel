package com.tracelink.dnp.sdk.models.moduledef;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.models.ProxyEvent;

import java.util.List;

public class HandlersInformation {
    private List<EventHandler> eventHandlers = Lists.newArrayList();
    private List<ProxyEvent> proxyHandlers = Lists.newArrayList();
    private List<MessageHandler> messageHandlers = Lists.newArrayList();
    private List<ConditionEventHandlerInfo> conditionEventHandlers = Lists.newArrayList();
    private List<TransitionEventHandlerInfo> transitionEventHandlers = Lists.newArrayList();
    private List<TransitionMessageHandlerInfo> transitionMessageHandlers = Lists.newArrayList();
    private List<MessageHandler> errorMessageHandlers = Lists.newArrayList();

    public HandlersInformation() {
    }

    public List<EventHandler> getEventHandlers() {
        return eventHandlers;
    }

    public void setEventHandlers(List<EventHandler> eventHandlers) {
        this.eventHandlers = eventHandlers;
    }

    public List<ProxyEvent> getProxyHandlers() {
        return proxyHandlers;
    }

    public void setProxyHandlers(List<ProxyEvent> proxyHandlers) {
        this.proxyHandlers = proxyHandlers;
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

    public void setConditionEventHandlers(List<ConditionEventHandlerInfo> conditionEventHandlers) {
        this.conditionEventHandlers = conditionEventHandlers;
    }

    public List<TransitionEventHandlerInfo> getTransitionEventHandlers() {
        return transitionEventHandlers;
    }

    public void setTransitionEventHandlers(List<TransitionEventHandlerInfo> transitionEventHandlers) {
        this.transitionEventHandlers = transitionEventHandlers;
    }

    public List<TransitionMessageHandlerInfo> getTransitionMessageHandlers() {
        return transitionMessageHandlers;
    }

    public void setTransitionMessageHandlers(List<TransitionMessageHandlerInfo> transitionMessageHandlers) {
        this.transitionMessageHandlers = transitionMessageHandlers;
    }


    public List<MessageHandler> getErrorMessageHandlers() {
        return errorMessageHandlers;
    }

    public void setErrorMessageHandlers(List<MessageHandler> errorMessageHandlers) {
        this.errorMessageHandlers = errorMessageHandlers;
    }
}