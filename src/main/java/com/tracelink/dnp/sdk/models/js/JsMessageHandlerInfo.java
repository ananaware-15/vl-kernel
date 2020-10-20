package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;

import java.util.List;

public class JsMessageHandlerInfo {
    private String messageType;
    private String messageService;
    private String handler;
    private List<String> uses = Lists.newArrayList();
    private List<String> policies = Lists.newArrayList();

    JsMessageHandlerInfo() {
    }

    public String getMessageType() {
        return messageType;
    }

    public void setMessageType(String messageType) {
        this.messageType = messageType;
    }

    public String getMessageService() {
        return messageService;
    }

    public void setMessageService(String messageService) {
        this.messageService = messageService;
    }

    public String getHandler() {
        return handler;
    }

    public void setHandler(String handler) {
        this.handler = handler;
    }

    public List<String> getUses() {
        return uses;
    }

    public void setUses(List<String> uses) {
        this.uses = uses;
    }

    public List<String> getPolicies() {
        return policies;
    }

    public void setPolicies(List<String> policies) {
        this.policies = policies;
    }
}
