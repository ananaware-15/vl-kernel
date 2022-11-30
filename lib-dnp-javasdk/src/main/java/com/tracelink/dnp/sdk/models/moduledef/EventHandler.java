package com.tracelink.dnp.sdk.models.moduledef;

import com.google.common.collect.Lists;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import java.util.List;

@SuppressWarnings("unused")
public class EventHandler extends HandlerInfo<EventHandler> {
    private String input;
    private String output;
    private boolean disableTranslation = false;
    private boolean disableLinking = false;
    private List<String> extendedTypeNames = Lists.newArrayList();

    public EventHandler() {
    }

    public String getInput() {
        return input;
    }

    public void setInput(String input) {
        this.input = input;
    }

    public EventHandler withInput(String input) {
        this.input = input;
        return this;
    }

    public String getOutput() {
        return output;
    }

    public void setOutput(String output) {
        this.output = output;
    }

    public EventHandler withOutput(String output) {
        this.output = output;
        return this;
    }

    public boolean isDisableTranslation() {
        return disableTranslation;
    }

    public void setDisableTranslation(boolean disableTranslation) {
        this.disableTranslation = disableTranslation;
    }

    public EventHandler withDisableTranslation(boolean disableTranslation) {
        this.disableTranslation = disableTranslation;
        return this;
    }

    public boolean isDisableLinking() {
        return disableLinking;
    }

    public void setDisableLinking(boolean disableLinking) {
        this.disableLinking = disableLinking;
    }

    public EventHandler withDisableLinking(boolean disableLinking) {
        this.disableLinking = disableLinking;
        return this;
    }

    public List<String> getExtendedTypeNames() {
        return extendedTypeNames;
    }

    public void setExtendedTypeNames(List<String> extendedTypeNames) {
        this.extendedTypeNames = extendedTypeNames;
    }

    public EventHandler withExtendedTypeNames(List<String> extendedTypeNames) {
        this.extendedTypeNames = extendedTypeNames;
        return this;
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
                .appendSuper(super.equals(obj))
                .append(input, that.input)
                .append(output, that.output)
                .append(disableTranslation, that.disableTranslation)
                .append(disableLinking, that.disableLinking)
                .append(extendedTypeNames, that.extendedTypeNames)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .appendSuper(super.hashCode())
                .append(input)
                .append(output)
                .append(disableTranslation)
                .append(disableLinking)
                .append(extendedTypeNames)
                .toHashCode();
    }
}
