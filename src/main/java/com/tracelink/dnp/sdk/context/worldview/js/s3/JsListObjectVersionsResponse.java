package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;

import java.util.List;
import java.util.stream.Collectors;

import static org.apache.commons.collections4.ListUtils.emptyIfNull;

@JsClass(displayName = "JsListObjectVersionsResponse",
        description = "The JS equivalent of S3 ListObjectVersionsResponse")
public class JsListObjectVersionsResponse {

    private Boolean isTruncated;
    private String name;
    private String prefix;
    private String delimiter;
    private Integer maxKeys;
    private String keyMarker;
    private String versionIdMarker;
    private String nextKeyMarker;
    private String nextVersionIdMarker;
    private List<JsObjectVersion> versions;
    private List<JsDeleteMarkerEntry> deleteMarkers;
    private List<String> commonPrefixes;
    private String encodingType;

    /**
     * Build a new JsListObjectVersionsResponse from an AWS response.
     *
     * @param listResponse - AWS response
     * @return new JsListObjectVersionsResponse
     */
    public static JsListObjectVersionsResponse fromAwsResponse(ListObjectVersionsResponse listResponse) {
        return new JsListObjectVersionsResponse()
                .withTruncated(listResponse.isTruncated())
                .withName(listResponse.name())
                .withPrefix(listResponse.prefix())
                .withDelimiter(listResponse.delimiter())
                .withMaxKeys(listResponse.maxKeys())
                .withKeyMarker(listResponse.keyMarker())
                .withVersionIdMarker(listResponse.versionIdMarker())
                .withNextKeyMarker(listResponse.nextKeyMarker())
                .withNextVersionIdMarker(listResponse.nextVersionIdMarker())
                .withVersions(emptyIfNull(listResponse.versions()).stream()
                        .map(JsObjectVersion::fromAwsResponse).collect(Collectors.toList()))
                .withDeleteMarkers(emptyIfNull(listResponse.deleteMarkers()).stream()
                        .map(JsDeleteMarkerEntry::fromAwsResponse).collect(Collectors.toList()))
                .withCommonPrefixes(emptyIfNull(listResponse.commonPrefixes()).stream()
                        .map(CommonPrefix::prefix).collect(Collectors.toList()))
                .withEncodingType(listResponse.encodingTypeAsString());
    }

    @JsProperty(type = Boolean.class, name = "isTruncated",
            description = "Indicates whether all results that satisfied the search criteria were returned or not.")
    @JsonProperty("isTruncated")
    public Boolean getTruncated() {
        return isTruncated;
    }

    public JsListObjectVersionsResponse withTruncated(Boolean truncated) {
        isTruncated = truncated;
        return this;
    }

    @JsProperty(type = String.class, name = "name",
            description = "The bucket name.")
    @JsonProperty("name")
    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public JsListObjectVersionsResponse withName(String name) {
        this.name = name;
        return this;
    }

    @JsProperty(type = String.class, name = "prefix",
            description = "Selects objects that start with the value supplied by this parameter.")
    @JsonProperty("prefix")
    public String getPrefix() {
        return prefix;
    }

    public void setPrefix(String prefix) {
        this.prefix = prefix;
    }

    public JsListObjectVersionsResponse withPrefix(String prefix) {
        this.prefix = prefix;
        return this;
    }

    @JsProperty(type = String.class, name = "delimiter",
            description = "The delimiter grouping the included keys.")
    @JsonProperty("delimiter")
    public String getDelimiter() {
        return delimiter;
    }

    public void setDelimiter(String delimiter) {
        this.delimiter = delimiter;
    }

    public JsListObjectVersionsResponse withDelimiter(String delimiter) {
        this.delimiter = delimiter;
        return this;
    }

    @JsProperty(type = Integer.class, name = "maxKeys",
            description = "Specifies the maximum number of objects to return.")
    @JsonProperty("maxKeys")
    public Integer getMaxKeys() {
        return maxKeys;
    }

    public void setMaxKeys(Integer maxKeys) {
        this.maxKeys = maxKeys;
    }

    public JsListObjectVersionsResponse withMaxKeys(Integer maxKeys) {
        this.maxKeys = maxKeys;
        return this;
    }

    @JsProperty(type = String.class, name = "keyMarker",
            description = "Marks the last key returned in a truncated response.")
    @JsonProperty("keyMarker")
    public String getKeyMarker() {
        return keyMarker;
    }

    public JsListObjectVersionsResponse withKeyMarker(String keyMarker) {
        this.keyMarker = keyMarker;
        return this;
    }

    @JsProperty(type = String.class, name = "versionIdMarker",
            description = "When the number of responses exceeds the value of MaxKeys, NextVersionIdMarker specifies "
                    + "the first object version not returned that satisfies the search criteria.")
    @JsonProperty("versionIdMarker")
    public String getVersionIdMarker() {
        return versionIdMarker;
    }

    public JsListObjectVersionsResponse withVersionIdMarker(String versionIdMarker) {
        this.versionIdMarker = versionIdMarker;
        return this;
    }

    @JsProperty(type = String.class, name = "nextKeyMarker",
            description = "When the number of responses exceeds the value of MaxKeys, NextKeyMarker specifies the "
                    + "first key not returned that satisfies the search criteria.")
    @JsonProperty("nextKeyMarker")
    public String getNextKeyMarker() {
        return nextKeyMarker;
    }

    public JsListObjectVersionsResponse withNextKeyMarker(String nextKeyMarker) {
        this.nextKeyMarker = nextKeyMarker;
        return this;
    }

    @JsProperty(type = String.class, name = "nextVersionIdMarker",
            description = "When the number of responses exceeds the value of MaxKeys, NextVersionIdMarker specifies "
                    + "the first object version not returned that satisfies the search criteria.")
    @JsonProperty("nextVersionIdMarker")
    public String getNextVersionIdMarker() {
        return nextVersionIdMarker;
    }

    public JsListObjectVersionsResponse withNextVersionIdMarker(String nextVersionIdMarker) {
        this.nextVersionIdMarker = nextVersionIdMarker;
        return this;
    }

    @JsProperty(type = JsObjectVersion.class, isArray = true, name = "versions",
            description = "Container for version information.")
    @JsonProperty("versions")
    public List<JsObjectVersion> getVersions() {
        return versions;
    }

    public JsListObjectVersionsResponse withVersions(List<JsObjectVersion> versions) {
        this.versions = versions;
        return this;
    }

    @JsProperty(type = JsDeleteMarkerEntry.class, isArray = true, name = "deleteMarkers",
            description = "Container for version information.")
    @JsonProperty("deleteMarkers")
    public List<JsDeleteMarkerEntry> getDeleteMarkers() {
        return deleteMarkers;
    }

    public JsListObjectVersionsResponse withDeleteMarkers(List<JsDeleteMarkerEntry> deleteMarkers) {
        this.deleteMarkers = deleteMarkers;
        return this;
    }

    @JsProperty(type = String.class, isArray = true, name = "commonPrefixes",
            description = "All of the keys rolled up into a common prefix count as a single return when calculating "
                    + "the number of returns.")
    @JsonProperty("commonPrefixes")
    public List<String> getCommonPrefixes() {
        return commonPrefixes;
    }

    public JsListObjectVersionsResponse withCommonPrefixes(List<String> commonPrefixes) {
        this.commonPrefixes = commonPrefixes;
        return this;
    }

    @JsProperty(type = String.class, name = "encodingType",
            description = "Encoding type used to encode object key names.")
    @JsonProperty("encodingType")
    public String getEncodingType() {
        return encodingType;
    }

    public JsListObjectVersionsResponse withEncodingType(String encodingType) {
        this.encodingType = encodingType;
        return this;
    }
}
