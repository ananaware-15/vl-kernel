package com.tracelink.dnp.sdk.models.rot;

import com.fasterxml.jackson.annotation.JsonProperty;

public class TLFieldType {
    @JsonProperty("fieldType")
    private String fieldType;

    @JsonProperty("ftProperties")
    private FtProperties ftProperties;

    public String getFieldType() {
        return fieldType;
    }

    public void setFieldType(String fieldType) {
        this.fieldType = fieldType;
    }

    public TLFieldType withFieldType(String fieldType) {
        setFieldType(fieldType);
        return this;
    }

    public FtProperties getFtProperties() {
        return ftProperties;
    }

    public void setFtProperties(FtProperties ftProperties) {
        this.ftProperties = ftProperties;
    }

    public TLFieldType withFtProperties(FtProperties ftProperties) {
        setFtProperties(ftProperties);
        return this;
    }
}
