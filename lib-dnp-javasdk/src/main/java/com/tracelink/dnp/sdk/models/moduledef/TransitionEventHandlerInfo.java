package com.tracelink.dnp.sdk.models.moduledef;


import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

public class TransitionEventHandlerInfo extends HandlerInfo<TransitionEventHandlerInfo> {
    private String fromState;
    private String toState;
    private String objectType;

    public TransitionEventHandlerInfo() {
    }

    public String getFromState() {
        return fromState;
    }

    public void setFromState(String fromState) {
        this.fromState = fromState;
    }

    public TransitionEventHandlerInfo withFromState(String fromState) {
        this.fromState = fromState;
        return this;
    }

    public String getToState() {
        return toState;
    }

    public void setToState(String toState) {
        this.toState = toState;
    }

    public TransitionEventHandlerInfo withToState(String toState) {
        this.toState = toState;
        return this;
    }

    public String getObjectType() {
        return objectType;
    }

    public void setObjectType(String objectType) {
        this.objectType = objectType;
    }

    public TransitionEventHandlerInfo withObjectType(String objectType) {
        this.objectType = objectType;
        return this;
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
                .appendSuper(super.equals(obj))
                .append(fromState, that.fromState)
                .append(toState, that.toState)
                .append(objectType, that.objectType)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .appendSuper(super.hashCode())
                .append(fromState)
                .append(toState)
                .append(objectType)
                .toHashCode();
    }
}
