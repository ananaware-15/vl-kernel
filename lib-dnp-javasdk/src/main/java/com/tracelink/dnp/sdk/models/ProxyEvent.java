package com.tracelink.dnp.sdk.models;

import io.vertx.core.json.Json;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

public class ProxyEvent {
    private String input;
    private String output;
    private String targetEvent;
    private String targetApp;
    private boolean disableTranslation = true;
    private boolean disableLinking = false;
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

    public String getTargetApp() {
        return targetApp;
    }

    public void setTargetApp(String targetApp) {
        this.targetApp = targetApp;
    }

    /**
     * Maven Plugin generates JSON file with field named "targetApp"
     * while the old proxy-events.yml file uses "targetAppName".  Try to support both.
     *
     * @return Target app
     */
    public String getTargetAppName() {
        return targetApp;
    }

    public void setTargetAppName(String targetApp) {
        this.targetApp = targetApp;
    }

    public boolean isDisableTranslation() {
        return disableTranslation;
    }

    public void setDisableTranslation(boolean disableTranslation) {
        this.disableTranslation = disableTranslation;
    }

    public boolean isDisableLinking() {
        return disableLinking;
    }

    public void setDisableLinking(boolean disableLinking) {
        this.disableLinking = disableLinking;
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

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (!(other instanceof ProxyEvent)) {
            return false;
        }

        ProxyEvent that = (ProxyEvent) other;
        return new EqualsBuilder()
                .append(disableTranslation, that.disableTranslation)
                .append(disableLinking, that.disableLinking)
                .append(input, that.input)
                .append(output, that.output)
                .append(targetEvent, that.targetEvent)
                .append(targetApp, that.targetApp)
                .append(policies, that.policies)
                .append(enforcementPoints, that.enforcementPoints)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(input)
                .append(output)
                .append(targetEvent)
                .append(targetApp)
                .append(disableTranslation)
                .append(disableLinking)
                .append(policies)
                .append(enforcementPoints)
                .toHashCode();
    }
}
