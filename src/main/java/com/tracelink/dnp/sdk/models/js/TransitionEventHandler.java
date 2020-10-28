package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;

import java.util.List;

public class TransitionEventHandler {
    private String fromState;
    private String toState;
    private String handler;
    private List<String> objectType = Lists.newArrayList();
    private List<String> uses = Lists.newArrayList();

    TransitionEventHandler(){
    }

    public String getFromState() {
        return fromState;
    }

    public void setFromState(String fromState) {
        this.fromState = fromState;
    }

    public String getToState() {
        return toState;
    }

    public void setToState(String toState) {
        this.toState = toState;
    }

    public String getHandler() {
        return handler;
    }

    public void setHandler(String handler) {
        this.handler = handler;
    }

    public List<String> getObjectType() {
        return objectType;
    }

    public void setObjectType(List<String> objectType) {
        this.objectType = objectType;
    }

    public List<String> getUses() {
        return uses;
    }

    public void setUses(List<String> uses) {
        this.uses = uses;
    }
}
