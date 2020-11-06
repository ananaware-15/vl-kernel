package com.tracelink.dnp.sdk.models.js;


import com.google.common.collect.Lists;

import java.util.List;

public class HandlersInformation {
    private List<EventHandler> eventHandlers = Lists.newArrayList();
    private List<MessageHandler> messageHandlers = Lists.newArrayList();
    private List<ConditionEventHandler> conditionEventHandlers = Lists.newArrayList();
    private List<TransitionEventHandler> transitionEventHandlers = Lists.newArrayList();

    public HandlersInformation() {
    }

    public List<EventHandler> getEventHandlers() {
        return eventHandlers;
    }

    public void setEventHandlers(List<EventHandler> eventHandlers) {
        this.eventHandlers = eventHandlers;
    }

    public List<MessageHandler> getMessageHandlers() {
        return messageHandlers;
    }

    public void setMessageHandlers(List<MessageHandler> messageHandlers) {
        this.messageHandlers = messageHandlers;
    }

    public List<ConditionEventHandler> getConditionEventHandlers() {
        return conditionEventHandlers;
    }

    public void setConditionEventHandlers(
            List<ConditionEventHandler> conditionEventHandlers) {
        this.conditionEventHandlers = conditionEventHandlers;
    }

    public List<TransitionEventHandler> getTransitionEventHandlers() {
        return transitionEventHandlers;
    }

    public void setTransitionEventHandlers(
            List<TransitionEventHandler> transitionEventHandlers) {
        this.transitionEventHandlers = transitionEventHandlers;
    }
}