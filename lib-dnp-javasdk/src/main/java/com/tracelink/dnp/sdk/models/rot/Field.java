package com.tracelink.dnp.sdk.models.rot;

import com.fasterxml.jackson.annotation.JsonProperty;

public class Field {
    @JsonProperty("tl_fieldType")
    private TLFieldType tlFieldType;

    @JsonProperty("tl_fieldRules")
    private FieldRule tlFieldRules;

    @JsonProperty("tl_isSystemField")
    private boolean tlIsSystemField;


    public TLFieldType getTlFieldType() {
        return tlFieldType;
    }

    public void setTlFieldType(TLFieldType tlFieldType) {
        this.tlFieldType = tlFieldType;
    }

    public FieldRule getTlFieldRules() {
        return tlFieldRules;
    }

    public void setTlFieldRules(FieldRule tlFieldRules) {
        this.tlFieldRules = tlFieldRules;
    }

    public boolean isTlIsSystemField() {
        return tlIsSystemField;
    }

    public void setTlIsSystemField(boolean tlIsSystemField) {
        this.tlIsSystemField = tlIsSystemField;
    }
}
