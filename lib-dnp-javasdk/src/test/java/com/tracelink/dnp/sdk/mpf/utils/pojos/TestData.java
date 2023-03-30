package com.tracelink.dnp.sdk.mpf.utils.pojos;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import java.util.List;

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
    @JsonProperty("nestedFieldArray")
    private List<NestedField> nestedFieldArray;

    @JsonProperty("doubleNestedFieldArray")
    private List<NestedArrayField> doubleNestedFieldArray;

    public TestData() {
    }

    @JsonProperty("field1")
    public String getField1() {
        return field1;
    }

    @JsonProperty("field1")
    public void setField1(String field1) {
        this.field1 = field1;
    }

    public TestData withField1(String field1) {
        this.field1 = field1;
        return this;
    }

    @JsonProperty("testPRESIGNEDURL")
    public String getTestPRESIGNEDURL() {
        return testPRESIGNEDURL;
    }

    @JsonProperty("testPRESIGNEDURL")
    public void setTestPRESIGNEDURL(String testPRESIGNEDURL) {
        this.testPRESIGNEDURL = testPRESIGNEDURL;
    }

    public TestData withTestPRESIGNEDURL(String testPRESIGNEDURL) {
        this.testPRESIGNEDURL = testPRESIGNEDURL;
        return this;
    }

    @JsonProperty("nestedField")
    public NestedField getNestedField() {
        return nestedField;
    }

    @JsonProperty("nestedField")
    public void setNestedField(NestedField nestedField) {
        this.nestedField = nestedField;
    }

    public TestData withNestedField(NestedField nestedField) {
        this.nestedField = nestedField;
        return this;
    }

    @JsonProperty("yourPresignedURL")
    public String getYourPresignedURL() {
        return yourPresignedURL;
    }

    @JsonProperty("yourPresignedURL")
    public void setYourPresignedURL(String yourPresignedURL) {
        this.yourPresignedURL = yourPresignedURL;
    }

    public TestData withYourPresignedURL(String yourPresignedURL) {
        this.yourPresignedURL = yourPresignedURL;
        return this;
    }

    @JsonProperty("nestedField2")
    public NestedField getNestedField2() {
        return nestedField2;
    }

    @JsonProperty("nestedField2")
    public void setNestedField2(NestedField nestedField2) {
        this.nestedField2 = nestedField2;
    }
    public TestData withNestedField2(NestedField nestedField2) {
        this.nestedField2 = nestedField2;
        return this;
    }

    @JsonProperty("presignedUrlNot")
    public String getPresignedUrlNot() {
        return presignedUrlNot;
    }

    @JsonProperty("presignedUrlNot")
    public void setPresignedUrlNot(String presignedUrlNot) {
        this.presignedUrlNot = presignedUrlNot;
    }

    public TestData withPresignedUrlNot(String presignedUrlNot) {
        this.presignedUrlNot = presignedUrlNot;
        return this;
    }

    @JsonProperty("nestedNoUrlField")
    public NestedNoUrlField getNestedNoUrlField() {
        return nestedNoUrlField;
    }

    @JsonProperty("nestedNoUrlField")
    public void setNestedNoUrlField(NestedNoUrlField nestedNoUrlField) {
        this.nestedNoUrlField = nestedNoUrlField;
    }

    public TestData withNestedNoUrlField(NestedNoUrlField nestedNoUrlField) {
        this.nestedNoUrlField = nestedNoUrlField;
        return this;
    }

    @JsonProperty("nestedFieldArray")
    public List<NestedField> getNestedFieldArray() {
        return nestedFieldArray;
    }

    @JsonProperty("nestedFieldArray")
    public void setNestedFieldArray(List<NestedField> nestedFieldArray) {
        this.nestedFieldArray = nestedFieldArray;
    }

    public TestData withNestedFieldArray(List<NestedField> nestedFieldArray) {
        this.nestedFieldArray = nestedFieldArray;
        return this;
    }

    @JsonProperty("doubleNestedFieldArray")
    public List<NestedArrayField> getDoubleNestedFieldArray() {
        return doubleNestedFieldArray;
    }

    @JsonProperty("doubleNestedFieldArray")
    public void setDoubleNestedFieldArray(List<NestedArrayField> doubleNestedFieldArray) {
        this.doubleNestedFieldArray = doubleNestedFieldArray;
    }

    public TestData withDoubleNestedFieldArray(List<NestedArrayField> doubleNestedFieldArray) {
        this.doubleNestedFieldArray = doubleNestedFieldArray;
        return this;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof TestData) {
            TestData other = (TestData) obj;
            if (!other.getPresignedUrlNot().equals(this.getPresignedUrlNot())) {
                System.out.print("data.presignedUrlNot values do not match");
            }
            if (!other.getTestPRESIGNEDURL().equals(this.getTestPRESIGNEDURL())) {
                System.out.print("data.testPRESIGNEDURL values do not match");
            }
            if (!other.getNestedField2().equals(this.getNestedField2())) {
                System.out.print("data.nestedField2 values do not match");
            }
            if (!other.getNestedField().equals(this.getNestedField())) {
                System.out.print("data.nestedField values do not match");
            }
            if (!other.getField1().equals(this.getField1())) {
                System.out.print("data.field1 values do not match");
            }
            if (!other.getNestedNoUrlField().equals(this.getNestedNoUrlField())) {
                System.out.print("data.nestedNoUrlField values do not match");
            }
            if (!other.getYourPresignedURL().equals(this.getYourPresignedURL())) {
                System.out.print("data.yourPresignedURL values do not match");
            }
            if (other.nestedFieldArray.size() != this.nestedFieldArray.size()) {
                System.out.println("data.nestedFieldArray lengths do not match");
            }
            return other.getPresignedUrlNot().equals(this.getPresignedUrlNot())
                    && other.getTestPRESIGNEDURL().equals(this.getTestPRESIGNEDURL())
                    && other.getNestedField2().equals(this.getNestedField2())
                    && other.getNestedField().equals(this.getNestedField())
                    && other.getField1().equals(this.getField1())
                    && other.getNestedNoUrlField().equals(this.getNestedNoUrlField())
                    && other.getYourPresignedURL().equals(this.getYourPresignedURL())
                    && compareArrayMembers(other.getNestedFieldArray());
        } else {
            return super.equals(obj);
        }
    }

    private boolean compareArrayMembers(List<NestedField> other) {
        boolean equals = true;
        for (int i = 0; i < other.size(); i++) {
            if (!other.get(i).equals(nestedFieldArray.get(i))) {
                System.out.println("NestedFields at index " + i + " of the nestedFieldArray do not match");
                equals = false;
            }
        }
        return equals;
    }
}