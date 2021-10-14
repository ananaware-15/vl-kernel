package com.tracelink.dnp.sdk.models.js;

import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

public class EventHandler {
    private String input;
    private String output;
    private String handler;
    private boolean disableTranslate = false;
    private String[] enforcementPoints = new String[0];

    EventHandler() {
    }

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

    public String getHandler() {
        return handler;
    }

    public void setHandler(String handler) {
        this.handler = handler;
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

        if (!(obj instanceof EventHandler)) {
            return false;
        }

        EventHandler that = (EventHandler) obj;
        return new EqualsBuilder()
                .append(input, that.input)
                .append(output, that.output)
                .append(handler, that.handler)
                .append(disableTranslate, that.disableTranslate)
                .append(enforcementPoints, that.enforcementPoints)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(input)
                .append(output)
                .append(handler)
                .append(disableTranslate)
                .append(enforcementPoints)
                .toHashCode();
    }

    public boolean isDisableTranslate() {
        return disableTranslate;
    }

    public void setDisableTranslate(boolean disableTranslate) {
        this.disableTranslate = disableTranslate;
    }
}
