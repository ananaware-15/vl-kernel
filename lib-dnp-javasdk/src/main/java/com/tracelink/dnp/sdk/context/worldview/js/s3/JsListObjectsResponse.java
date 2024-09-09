package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;

import java.util.List;
import java.util.stream.Collectors;

import static org.apache.commons.collections4.ListUtils.emptyIfNull;

@JsClass(displayName = "S3ListObjectsResponse",
        description = "Summary information about the objects in an S3 bucket")
public class JsListObjectsResponse {

    private Boolean isTruncated;
    private List<JsListObject> contents;
    private String name;
    private String prefix;
    private String delimiter;
    private Integer maxKeys;
    private List<String> commonPrefixes;
    private String encodingType;
    private Integer keyCount;
    private String continuationToken;
    private String nextContinuationToken;
    private String startAfter;

    /**
     * Build a new JsListObjectsResponse from an AWS response.
     *
     * @param listResponse - AWS response
     * @return new JsListObjectsResponse
     */
    public static JsListObjectsResponse fromAwsResponse(ListObjectsV2Response listResponse) {
        return new JsListObjectsResponse()
                .withTruncated(listResponse.isTruncated())
                .withContents(emptyIfNull(listResponse.contents()).stream()
                        .map(JsListObject::fromAwsResponse).collect(Collectors.toList()))
                .withName(listResponse.name())
                .withPrefix(listResponse.prefix())
                .withDelimiter(listResponse.delimiter())
                .withMaxKeys(listResponse.maxKeys())
                .withCommonPrefixes(emptyIfNull(listResponse.commonPrefixes()).stream()
                        .map(CommonPrefix::prefix).collect(Collectors.toList()))
                .withEncodingType(listResponse.encodingTypeAsString())
                .withKeyCount(listResponse.keyCount())
                .withContinuationToken(listResponse.continuationToken())
                .withNextContinuationToken(listResponse.nextContinuationToken())
                .withStartAfter(listResponse.startAfter());
    }

    @JsonProperty("isTruncated")
    public Boolean getTruncated() {
        return isTruncated;
    }

    @JsonProperty("isTruncated")
    public void setTruncated(Boolean truncated) {
        isTruncated = truncated;
    }

    public JsListObjectsResponse withTruncated(Boolean truncated) {
        isTruncated = truncated;
        return this;
    }

    @JsonProperty("contents")
    @JsProperty(type = JsListObject.class,
            isArray = true,
            name = "contents",
            description = "Array of S3ListObjects that represent the objects in the bucket")
    public List<JsListObject> getContents() {
        return contents;
    }

    public void setContents(List<JsListObject> contents) {
        this.contents = contents;
    }

    public JsListObjectsResponse withContents(List<JsListObject> contents) {
        this.contents = contents;
        return this;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public JsListObjectsResponse withName(String name) {
        this.name = name;
        return this;
    }

    public String getPrefix() {
        return prefix;
    }

    public void setPrefix(String prefix) {
        this.prefix = prefix;
    }

    public JsListObjectsResponse withPrefix(String prefix) {
        this.prefix = prefix;
        return this;
    }

    public String getDelimiter() {
        return delimiter;
    }

    public void setDelimiter(String delimiter) {
        this.delimiter = delimiter;
    }

    public JsListObjectsResponse withDelimiter(String delimiter) {
        this.delimiter = delimiter;
        return this;
    }

    public Integer getMaxKeys() {
        return maxKeys;
    }

    public void setMaxKeys(Integer maxKeys) {
        this.maxKeys = maxKeys;
    }

    public JsListObjectsResponse withMaxKeys(Integer maxKeys) {
        this.maxKeys = maxKeys;
        return this;
    }

    public List<String> getCommonPrefixes() {
        return commonPrefixes;
    }

    public void setCommonPrefixes(List<String> commonPrefixes) {
        this.commonPrefixes = commonPrefixes;
    }

    public JsListObjectsResponse withCommonPrefixes(List<String> commonPrefixes) {
        this.commonPrefixes = commonPrefixes;
        return this;
    }

    public String getEncodingType() {
        return encodingType;
    }

    public void setEncodingType(String encodingType) {
        this.encodingType = encodingType;
    }

    public JsListObjectsResponse withEncodingType(String encodingType) {
        this.encodingType = encodingType;
        return this;
    }

    public Integer getKeyCount() {
        return keyCount;
    }

    public void setKeyCount(Integer keyCount) {
        this.keyCount = keyCount;
    }

    public JsListObjectsResponse withKeyCount(Integer keyCount) {
        this.keyCount = keyCount;
        return this;
    }

    public String getContinuationToken() {
        return continuationToken;
    }

    public void setContinuationToken(String continuationToken) {
        this.continuationToken = continuationToken;
    }

    public JsListObjectsResponse withContinuationToken(String continuationToken) {
        this.continuationToken = continuationToken;
        return this;
    }

    public String getNextContinuationToken() {
        return nextContinuationToken;
    }

    public void setNextContinuationToken(String nextContinuationToken) {
        this.nextContinuationToken = nextContinuationToken;
    }

    public JsListObjectsResponse withNextContinuationToken(String nextContinuationToken) {
        this.nextContinuationToken = nextContinuationToken;
        return this;
    }

    public String getStartAfter() {
        return startAfter;
    }

    public void setStartAfter(String startAfter) {
        this.startAfter = startAfter;
    }

    public JsListObjectsResponse withStartAfter(String startAfter) {
        this.startAfter = startAfter;
        return this;
    }
}
