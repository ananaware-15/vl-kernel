package com.tracelink.dnp.sdk.mpf.utils.pojos;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"testPresignedUrl", "field2", "anotherPresignedUrl","macpresignedUrl","us_presignedurl"})
public class NestedField {
    @JsonProperty("testPresignedUrl")
    private String testPresignedUrl;
    @JsonProperty("field2")
    private String field2;
    @JsonProperty("anotherPresignedUrl")
    private String anotherPresignedUrl;
    @JsonProperty("macpresignedUrl")
    private String macpresignedUrl;
    @JsonProperty("us_presignedurl")
    private String uspresignedurl;
    public NestedField() {}
    public String getTestPresignedUrl() {
        return testPresignedUrl;
    }
    public void setTestPresignedurl(String testPresignedUrl) {
        this.testPresignedUrl = testPresignedUrl;
    }
    public NestedField withTestPresignedurl(String testPresignedUrl) {
        this.testPresignedUrl = testPresignedUrl;
        return this;
    }
    public String getField2() {
        return field2;
    }
    public void setField2(String field2) {
        this.field2 = field2;
    }
    public NestedField withField2(String field2) {
        this.field2 = field2;
        return this;
    }
    public String getAnotherPresignedUrl() {
        return anotherPresignedUrl;
    }
    public void setAnotherPresignedUrl(String anotherPresignedUrl) {
        this.anotherPresignedUrl = anotherPresignedUrl;
    }
    public NestedField withAnotherPresignedUrl(String anotherPresignedUrl) {
        this.anotherPresignedUrl = anotherPresignedUrl;
        return this;
    }
    public String getMacpresignedUrl() {
        return macpresignedUrl;
    }
    public void setMacpresignedUrl(String macpresignedUrl) {
        this.macpresignedUrl = macpresignedUrl;
    }
    public NestedField withMacpresignedUrl(String macpresignedUrl) {
        this.macpresignedUrl = macpresignedUrl;
        return this;
    }
    public String getUspresignedurl() {
        return uspresignedurl;
    }
    public void setUspresignedurl(String uspresignedurl) {
        this.uspresignedurl = uspresignedurl;
    }
    public NestedField withUspresignedurl(String uspresignedurl) {
        this.uspresignedurl = uspresignedurl;
        return this;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof NestedField) {
            NestedField other = (NestedField) obj;
            return other.getField2().equals(this.getField2())
                    && other.getUspresignedurl().equals(this.getUspresignedurl())
                    && other.getMacpresignedUrl().equals(this.getMacpresignedUrl())
                    && other.getAnotherPresignedUrl().equals(this.getAnotherPresignedUrl())
                    && other.getTestPresignedUrl().equals(this.getTestPresignedUrl());
        } else {
            return super.equals(obj);
        }
    }
}