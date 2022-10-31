package com.tracelink.dnp.sdk.mpf.utils.pojos;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"field1", "testPRESIGNEDURL", "yourPresignedURL", "nestedField", "nestedField2", "presignedUrlNot", "nestedNoUrlField"})
public class TestData {
    @JsonProperty("field1")
    private String field1;
    @JsonProperty("testPRESIGNEDURL")
    private String testPRESIGNEDURL;
    @JsonProperty("yourPresignedURL")
    private String yourPresignedURL;
    @JsonProperty("presignedUrlNot")
    private String presignedUrlNot;
    @JsonProperty("nestedField")
    private NestedField nestedField;
    @JsonProperty("nestedField2")
    private NestedField nestedField2;
    @JsonProperty("nestedNoUrlField")
    private NestedNoUrlField nestedNoUrlField;

    public TestData() {
    }

    public String getField1() {
        return field1;
    }

    public void setField1(String field1) {
        this.field1 = field1;
    }
    public TestData withField1(String field1) {
        this.field1 = field1;
        return this;
    }

    public String getTestPRESIGNEDURL() {
        return testPRESIGNEDURL;
    }

    public void setTestPRESIGNEDURL(String testPRESIGNEDURL) {
        this.testPRESIGNEDURL = testPRESIGNEDURL;
    }
    public TestData withTestPRESIGNEDURL(String testPRESIGNEDURL) {
        this.testPRESIGNEDURL = testPRESIGNEDURL;
        return this;
    }

    public NestedField getNestedField() {
        return nestedField;
    }

    public void setNestedField(NestedField nestedField) {
        this.nestedField = nestedField;
    }
    public TestData withNestedField(NestedField nestedField) {
        this.nestedField = nestedField;
        return this;
    }

    public String getYourPresignedURL() {
        return yourPresignedURL;
    }

    public void setYourPresignedURL(String yourPresignedURL) {
        this.yourPresignedURL = yourPresignedURL;
    }
    public TestData withYourPresignedURL(String yourPresignedURL) {
        this.yourPresignedURL = yourPresignedURL;
        return this;
    }

    public NestedField getNestedField2() {
        return nestedField2;
    }

    public void setNestedField2(NestedField nestedField2) {
        this.nestedField2 = nestedField2;
    }
    public TestData withNestedField2(NestedField nestedField2) {
        this.nestedField2 = nestedField2;
        return this;
    }

    public String getPresignedUrlNot() {
        return presignedUrlNot;
    }

    public void setPresignedUrlNot(String presignedUrlNot) {
        this.presignedUrlNot = presignedUrlNot;
    }
    public TestData withPresignedUrlNot(String presignedUrlNot) {
        this.presignedUrlNot = presignedUrlNot;
        return this;
    }

    public NestedNoUrlField getNestedNoUrlField() {
        return nestedNoUrlField;
    }

    public void setNestedNoUrlField(NestedNoUrlField nestedNoUrlField) {
        this.nestedNoUrlField = nestedNoUrlField;
    }
    public TestData withNestedNoUrlField(NestedNoUrlField nestedNoUrlField) {
        this.nestedNoUrlField = nestedNoUrlField;
        return this;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof TestData) {
            TestData other = (TestData) obj;
            return other.getPresignedUrlNot().equals(this.getPresignedUrlNot())
                    && other.getTestPRESIGNEDURL().equals(this.getTestPRESIGNEDURL())
                    && other.getNestedField2().equals(this.getNestedField2())
                    && other.getNestedField().equals(this.getNestedField())
                    && other.getField1().equals(this.getField1())
                    && other.getNestedNoUrlField().equals(this.getNestedNoUrlField())
                    && other.getYourPresignedURL().equals(this.getYourPresignedURL());
        } else {
            return super.equals(obj);
        }
    }
}