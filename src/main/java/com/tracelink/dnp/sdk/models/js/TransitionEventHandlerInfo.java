package com.tracelink.dnp.sdk.models.js;


import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

public class TransitionEventHandlerInfo {
    private String fromState;
    private String toState;
    private String handler;
    private String objectType;
    private String[] enforcementPoints = new String[0];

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

    public String getHandler() {
        return handler;
    }

    public void setHandler(String handler) {
        this.handler = handler;
    }

    public String getObjectType() {
        return objectType;
    }

    public void setObjectType(String objectType) {
        this.objectType = objectType;
    }

    public String[] getEnforcementPoints() {
        return enforcementPoints;
    }

    public void setEnforcementPoints(String[] enforcementPoints) {
        this.enforcementPoints = enforcementPoints;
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
                .append(fromState)
                .append(toState)
                .append(handler)
                .append(objectType)
                .append(enforcementPoints)
                .toHashCode();
    }
}
