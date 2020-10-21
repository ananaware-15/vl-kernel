package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.annotation.TLMessageHandler;

import java.lang.annotation.Annotation;
import java.util.List;

public class MessageHandler {
    private String messageType;
    private String messageService;
    private String handler;
    private List<String> uses = Lists.newArrayList();
    private List<String> policies = Lists.newArrayList();

    MessageHandler() {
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

    /**
     * @return a TLMessageHandler containing the info of this object.
     */
    public TLMessageHandler toTlMessageHandler() {
        return new TLMessageHandler() {
            @Override
            public Class<? extends Annotation> annotationType() {
                return TLMessageHandler.class;
            }

            @Override
            public String messageType() {
                return messageType;
            }

            @Override
            public String messageService() {
                return messageService;
            }

            @Override
            public String[] uses() {
                return uses.toArray(new String[0]);
            }

            @Override
            public String[] policies() {
                return policies.toArray(new String[0]);
            }
        };
    }
}
