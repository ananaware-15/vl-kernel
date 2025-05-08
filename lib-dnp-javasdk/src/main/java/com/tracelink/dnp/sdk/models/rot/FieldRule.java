package com.tracelink.dnp.sdk.models.rot;

import com.fasterxml.jackson.annotation.JsonProperty;

public class FieldRule {
    @JsonProperty("isNotEditable")
    private Boolean isNotEditable;

    @JsonProperty("isRequired")
    private Boolean isRequired;

    public Boolean getNotEditable() {
        return isNotEditable;
    }

    public void setNotEditable(Boolean notEditable) {
        isNotEditable = notEditable;
    }

    public Boolean getRequired() {
        return isRequired;
    }

    public void setRequired(Boolean required) {
        isRequired = required;
    }
// Getters and setters
}
