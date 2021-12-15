package com.tracelink.dnp.sdk.models.js;


import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

public class TransitionEventHandlerInfo extends HandlerInfo<TransitionEventHandlerInfo> {
    private String fromState;
    private String toState;
    private String objectType;

    TransitionEventHandlerInfo() {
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

    public String getObjectType() {
        return objectType;
    }

    public void setObjectType(String objectType) {
        this.objectType = objectType;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (!(obj instanceof TransitionEventHandlerInfo)) {
            return false;
        }

        TransitionEventHandlerInfo that = (TransitionEventHandlerInfo) obj;
        return new EqualsBuilder()
                .append(handlerStyle, that.handlerStyle)
                .append(fromState, that.fromState)
                .append(toState, that.toState)
                .append(handler, that.handler)
                .append(objectType, that.objectType)
                .append(enforcementPoints, that.enforcementPoints)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(handlerStyle)
                .append(fromState)
                .append(toState)
                .append(handler)
                .append(objectType)
                .append(enforcementPoints)
                .toHashCode();
    }
}
