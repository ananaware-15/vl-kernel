package com.tracelink.dnp.sdk.models.moduledef;

public class TransitionMessageHandlerInfo extends HandlerInfo<TransitionMessageHandlerInfo> {
    private String fromState;
    private String toState;
    private String messageType;
    private String displayActionName;
    private String displayActionDescription;
    private String objectType;
    private String encoded;
    private Boolean defaultSubscription;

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

    public String getMessageType() {
        return messageType;
    }

    public void setMessageType(String messageType) {
        this.messageType = messageType;
    }

    public String getDisplayActionName() {
        return displayActionName;
    }

    public void setDisplayActionName(String displayActionName) {
        this.displayActionName = displayActionName;
    }

    public String getDisplayActionDescription() {
        return displayActionDescription;
    }

    public void setDisplayActionDescription(String displayActionDescription) {
        this.displayActionDescription = displayActionDescription;
    }

    public String getObjectType() {
        return objectType;
    }

    public void setObjectType(String objectType) {
        this.objectType = objectType;
    }

    public String getEncoded() {
        return encoded;
    }

    public void setEncoded(String encoded) {
        this.encoded = encoded;
    }

    public Boolean getDefaultSubscription() {
        return defaultSubscription;
    }

    public void setDefaultSubscription(Boolean defaultSubscription) {
        this.defaultSubscription = defaultSubscription;
    }
}
