package com.tracelink.dnp.sdk.models;

import io.vertx.core.json.Json;

public class ProxyEvent {
    private String input;
    private String output;
    private String targetEvent;
    private String targetAppName;
    private boolean disableTranslation = true;
    private String[] policies = new String[0];
    private String[] enforcementPoints = new String[0];

    public String getInput() {
        return input;
    }

    public void setInput(String input) {
        this.input = input;
    }

    public String getOutput() {
        return output;
    }

    public void setOutput(String output) {
        this.output = output;
    }

    public String getTargetEvent() {
        return targetEvent;
    }

    public void setTargetEvent(String targetEvent) {
        this.targetEvent = targetEvent;
    }

    public String getTargetAppName() {
        return targetAppName;
    }

    public void setTargetAppName(String targetAppName) {
        this.targetAppName = targetAppName;
    }

    public String[] getPolicies() {
        return policies;
    }

    public void setPolicies(String[] policies) {
        this.policies = policies;
    }

    public String[] getEnforcementPoints() {
        return enforcementPoints;
    }

    public void setEnforcementPoints(String[] enforcementPoints) {
        this.enforcementPoints = enforcementPoints;
    }

    @Override
    public String toString() {
        return Json.encode(this);
    }

    public boolean isDisableTranslation() {
        return disableTranslation;
    }

    public void setDisableTranslation(boolean disableTranslation) {
        this.disableTranslation = disableTranslation;
    }
}
