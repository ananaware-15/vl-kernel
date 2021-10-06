package com.tracelink.dnp.sdk.models.js;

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
}
