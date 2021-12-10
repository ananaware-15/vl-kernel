package com.tracelink.dnp.sdk.models.js;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.handlers.messages.common.MessageHandlerType;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.Map;

public class MessageHandler {
    @JsonIgnore
    private static final Map<String, MessageHandlerType> SUPPORTED_HANDLER_TYPES = Map.of(
            "activity", MessageHandlerType.ACTIVITY_JS,
            "decider", MessageHandlerType.DECIDER_JS,
            "notification", MessageHandlerType.NOTIFICATION_JS);
    private HandlerStyle handlerStyle;
    private String messageType;
    private String messageService;
    private String handler;
    private String handlerType;
    private int handlerVersion = 1;
    private boolean disableTranslate = false;
    private String[] enforcementPoints = new String[0];
    private List<String> extendedTypeNames = Lists.newArrayList();
    private List<Transition> transitions = Lists.newArrayList();

    MessageHandler() {
    }

    public HandlerStyle getHandlerStyle() {
        return handlerStyle;
    }

    public void setHandlerStyle(HandlerStyle handlerStyle) {
        this.handlerStyle = handlerStyle;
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

    public void setHandlerType(String handlerType) {
        this.handlerType = handlerType;
    }

    public MessageHandlerType getHandlerTypeAsEnum() {
        return SUPPORTED_HANDLER_TYPES.get(this.handlerType);
    }

    public String[] getEnforcementPoints() {
        return enforcementPoints;
    }

    public int getHandlerVersion() {
        return handlerVersion;
    }

    public void setHandlerVersion(int handlerVersion) {
        this.handlerVersion = handlerVersion;
    }

    public boolean isDisableTranslate() {
        return disableTranslate;
    }

    public void setDisableTranslate(boolean disableTranslate) {
        this.disableTranslate = disableTranslate;
    }

    public void setEnforcementPoints(String[] enforcementPoints) {
        this.enforcementPoints = enforcementPoints;
    }

    public List<String> getExtendedTypeNames() {
        return extendedTypeNames;
    }

    public void setExtendedTypeNames(List<String> extendedTypeNames) {
        this.extendedTypeNames = extendedTypeNames;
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
            public boolean disableTranslation() {
                return disableTranslate;
            }

            @Override
            public String messageService() {
                return messageService;
            }

            @Override
            public String[] uses() {
                return new String[0];
            }

            @Override
            public String[] policies() {
                return new String[0];
            }

            @Override
            public String[] enforcementPoints() {
                return enforcementPoints;
            }
        };
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (!(obj instanceof MessageHandler)) {
            return false;
        }

        MessageHandler that = (MessageHandler) obj;
        return new EqualsBuilder()
                .append(messageType, that.messageType)
                .append(messageService, that.messageService)
                .append(handler, that.handler)
                .append(handlerType, that.handlerType)
                .append(enforcementPoints, that.enforcementPoints)
                .append(extendedTypeNames, that.extendedTypeNames)
                .append(transitions, that.transitions)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(messageType)
                .append(messageService)
                .append(handler)
                .append(handlerType)
                .append(enforcementPoints)
                .append(extendedTypeNames)
                .append(transitions)
                .toHashCode();
    }
}
