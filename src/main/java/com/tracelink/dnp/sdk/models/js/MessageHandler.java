package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.sdk.handlers.messages.common.MessageHandlerType;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.Map;

public class MessageHandler {
    private static final Map<String, MessageHandlerType> SUPPORTED_HANDLER_TYPES = Map.of(
            "activity", MessageHandlerType.ACTIVITY_JS,
            "decider", MessageHandlerType.DECIDER_JS,
            "notification", MessageHandlerType.NOTIFICATION_JS);
    private String messageType;
    private String messageService;
    private String handler;
    private String handlerType;
    private List<String> uses = Lists.newArrayList();
    private List<String> policies = Lists.newArrayList();
    private List<Transition> transitions = Lists.newArrayList();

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

    public String getHandlerType() {
        return handlerType;
    }

    /**
     * @param handlerType the handler type.
     */
    public void setHandlerType(String handlerType) {
        if (!SUPPORTED_HANDLER_TYPES.containsKey(handlerType)) {
            throw new IllegalArgumentException("The handler type " + handlerType + "is not supported. "
                    + "Supported types are " + SUPPORTED_HANDLER_TYPES.keySet());
        }
        this.handlerType = handlerType;
    }

    public MessageHandlerType getHandlerTypeAsEnum() {
        return SUPPORTED_HANDLER_TYPES.get(this.handlerType);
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

    public List<Transition> getTransitions() {
        return transitions;
    }

    public void setTransitions(List<Transition> transitions) {
        this.transitions = transitions;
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
