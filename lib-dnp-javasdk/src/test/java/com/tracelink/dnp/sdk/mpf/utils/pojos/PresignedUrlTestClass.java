package com.tracelink.dnp.sdk.mpf.utils.pojos;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.tracelink.dnp.api.TLObject;

@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"id", "objectType", "data", "mypresignedurl", "wfpresignedUrl", "dmPresignedURL"})
public class PresignedUrlTestClass implements TLObject {
    @JsonProperty("id")
    private String id;
    @JsonProperty("objectType")
    private String objectType;
    @JsonProperty("data")
    private TestData data;
    @JsonProperty("mypresignedurl")
    private String mypresignedurl;
    @JsonProperty("wfpresignedUrl")
    private String wfpresignedUrl;
    @JsonProperty("dmPresignedURL")
    private String dmPresignedURL;

    public PresignedUrlTestClass() {
    }

    @JsonProperty("id")
    public String getId() {
        return id;
    }

    @JsonProperty("id")
    public void setId(String id) {
        this.id = id;
    }
    public PresignedUrlTestClass withId(String id) {
        this.id = id;
        return this;
    }

    @JsonProperty("objectType")
    public String getObjectType() {
        return objectType;
    }

    @JsonProperty("objectType")
    public void setObjectType(String objectType) {
        this.objectType = objectType;
    }
    public PresignedUrlTestClass withObjectType(String objectType) {
        this.objectType = objectType;
        return this;
    }

    @JsonProperty("data")
    public TestData getData() {
        return data;
    }

    @JsonProperty("data")
    public void setData(TestData data) {
        this.data = data;
    }
    public PresignedUrlTestClass withData(TestData data) {
        this.data = data;
        return this;
    }

    @JsonProperty("mypresignedurl")
    public String getMypresignedurl() {
        return mypresignedurl;
    }

    @JsonProperty("mypresignedurl")
    public void setMypresignedurl(String mypresignedurl) {
        this.mypresignedurl = mypresignedurl;
    }

    public PresignedUrlTestClass withMypresignedurl(String mypresignedurl) {
        this.mypresignedurl = mypresignedurl;
        return this;
    }

    @JsonProperty("wfpresignedUrl")
    public String getWfpresignedUrl() {
        return wfpresignedUrl;
    }

    @JsonProperty("wfpresignedUrl")
    public void setWfpresignedUrl(String wfpresignedUrl) {
        this.wfpresignedUrl = wfpresignedUrl;
    }

    public PresignedUrlTestClass withWfpresignedUrl(String wfpresignedUrl) {
        this.wfpresignedUrl = wfpresignedUrl;
        return this;
    }

    @JsonProperty("dmPresignedURL")
    public String getDmPresignedURL() {
        return dmPresignedURL;
    }

    @JsonProperty("dmPresignedURL")
    public void setDmPresignedURL(String dmPresignedURL) {
        this.dmPresignedURL = dmPresignedURL;
    }

    public PresignedUrlTestClass withDmPresignedURL(String dmPresignedURL) {
        this.dmPresignedURL = dmPresignedURL;
        return this;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof PresignedUrlTestClass) {
            PresignedUrlTestClass other = (PresignedUrlTestClass) obj;
            if (!other.getData().equals(this.getData())) {
                System.out.print("data values do not match");
            }
            if (!other.getMypresignedurl().equals(this.getMypresignedurl())) {
                System.out.print("mypresignedurl values do not match");
            }
            if (!other.getDmPresignedURL().equals(this.getDmPresignedURL())) {
                System.out.print("dmPresignedURL values do not match");
            }
            if (!other.getWfpresignedUrl().equals(this.getWfpresignedUrl())) {
                System.out.print("wfpresignedUrl values do not match");
            }
            if (!other.getId().equals(this.getId())) {
                System.out.print("id values do not match");
            }
            if (!other.getObjectType().equals(this.getObjectType())) {
                System.out.print("objectType values do not match");
            }
            return other.getData().equals(this.getData())
                    && other.getMypresignedurl().equals(this.getMypresignedurl())
                    && other.getDmPresignedURL().equals(this.getDmPresignedURL())
                    && other.getWfpresignedUrl().equals(this.getWfpresignedUrl())
                    && other.getId().equals(this.getId())
                    && other.getObjectType().equals(this.getObjectType());
        } else {
            return super.equals(obj);
        }
    }
}