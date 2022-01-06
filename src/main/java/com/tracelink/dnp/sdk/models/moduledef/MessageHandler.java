package com.tracelink.dnp.sdk.models.moduledef;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.handlers.messages.MessageHandlerType;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@SuppressWarnings("unused")
public class MessageHandler extends HandlerInfo<MessageHandler> {
    private static final String HANDLER_TYPE_ACTIVITY = "activity";
    private static final String HANDLER_TYPE_DECIDER = "decider";
    private static final String HANDLER_TYPE_NOTIFICATION = "notification";

    private static final Map<String, MessageHandlerType> HANDLER_TYPES_NONRX = Map.of(
            HANDLER_TYPE_ACTIVITY, MessageHandlerType.ACTIVITY_NONRX,
            HANDLER_TYPE_DECIDER, MessageHandlerType.DECIDER_NONRX,
            HANDLER_TYPE_NOTIFICATION, MessageHandlerType.NOTIFICATION_NONRX);

    private static final Map<String, MessageHandlerType> HANDLER_TYPES_RX = Map.of(
            HANDLER_TYPE_ACTIVITY, MessageHandlerType.ACTIVITY_RX,
            HANDLER_TYPE_DECIDER, MessageHandlerType.DECIDER_RX,
            HANDLER_TYPE_NOTIFICATION, MessageHandlerType.NOTIFICATION_RX);

    private static final Map<String, MessageHandlerType> HANDLER_TYPES_JS = Map.of(
            HANDLER_TYPE_ACTIVITY, MessageHandlerType.ACTIVITY_JS,
            HANDLER_TYPE_DECIDER, MessageHandlerType.DECIDER_JS,
            HANDLER_TYPE_NOTIFICATION, MessageHandlerType.NOTIFICATION_JS);

    private static final Map<HandlerStyle, Map<String, MessageHandlerType>> HANDLER_TYPES = Map.of(
            HandlerStyle.NON_RX, HANDLER_TYPES_NONRX,
            HandlerStyle.RX, HANDLER_TYPES_RX,
            HandlerStyle.JS, HANDLER_TYPES_JS);

    private String messageType;
    private String messageService;
    private String handlerType;
    private int handlerVersion = 1;
    private boolean disableTranslation = false;
    private List<String> extendedTypeNames = Lists.newArrayList();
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

    public String getHandlerType() {
        return handlerType;
    }

    public void setHandlerType(String handlerType) {
        this.handlerType = handlerType;
    }

    /**
     * Get the handler type as a MessageHandlerType.
     *
     * @return MessageHandlerType
     */
    @JsonIgnore
    public MessageHandlerType getHandlerTypeAsEnum() {
        return Optional.ofNullable(HANDLER_TYPES.get(handlerStyle))
                .map(map -> map.get(handlerType))
                .orElse(null);
    }

    public int getHandlerVersion() {
        return handlerVersion;
    }

    public void setHandlerVersion(int handlerVersion) {
        this.handlerVersion = handlerVersion;
    }

    public boolean isDisableTranslation() {
        return disableTranslation;
    }

    public void setDisableTranslation(boolean disableTranslation) {
        this.disableTranslation = disableTranslation;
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
                return disableTranslation;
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
                .appendSuper(super.equals(obj))
                .append(messageType, that.messageType)
                .append(messageService, that.messageService)
                .append(handlerType, that.handlerType)
                .append(handlerVersion, that.handlerVersion)
                .append(disableTranslation, that.disableTranslation)
                .append(extendedTypeNames, that.extendedTypeNames)
                .append(transitions, that.transitions)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .appendSuper(super.hashCode())
                .append(messageType)
                .append(messageService)
                .append(handlerType)
                .append(handlerVersion)
                .append(disableTranslation)
                .append(extendedTypeNames)
                .append(transitions)
                .toHashCode();
    }
}
