package com.tracelink.dnp.sdk.models.moduledef;

import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

public class Transition {
    private String fromState;
    private String toState;
    private String objectType;
    private Boolean defaultSubscription;

    Transition() {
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

    public Boolean getDefaultSubscription() {
        return defaultSubscription;
    }

    public void setDefaultSubscription(Boolean defaultSubscription) {
        this.defaultSubscription = defaultSubscription;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (!(obj instanceof Transition)) {
            return false;
        }

        Transition that = (Transition) obj;
        return new EqualsBuilder()
                .append(fromState, that.fromState)
                .append(toState, that.toState)
                .append(objectType, that.objectType)
                .append(defaultSubscription, that.defaultSubscription)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(fromState)
                .append(toState)
                .append(objectType)
                .append(defaultSubscription)
                .toHashCode();
    }
}
