package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;

@JsClass(displayName = "JsHeadObjectResponse",
        description = "The response of performing a HEAD operation on an object")
public class JsHeadObjectResponse {

    private Boolean deleteMarker;
    private String expiration;
    private String lastModified;
    private Long contentLength;
    private String etag;
    private String versionId;
    private String contentDisposition;
    private String contentEncoding;
    private String contentLanguage;
    private String contentType;
    private Integer partsCount;
    private Map<String, String> metadata;

    /**
     * Build a new JsHeadObjectResponse from an AWS response.
     *
     * @param response - AWS response
     * @return new JsPutObjectResponse
     */
    public static JsHeadObjectResponse fromAwsResponse(HeadObjectResponse response) {
        return new JsHeadObjectResponse()
                .withDeleteMarker(response.deleteMarker())
                .withExpiration(response.expiration())
                .withLastModified(toString(response.lastModified()))
                .withContentLength(response.contentLength())
                .withEtag(response.eTag())
                .withVersionId(response.versionId())
                .withContentDisposition(response.contentDisposition())
                .withContentEncoding(response.contentEncoding())
                .withContentLanguage(response.contentLanguage())
                .withContentType(response.contentType())
                .withPartsCount(response.partsCount())
                .withMetadata(response.metadata());
    }

    @JsonProperty("deleteMarker")
    public Boolean getDeleteMarker() {
        return deleteMarker;
    }

    public JsHeadObjectResponse withDeleteMarker(Boolean deleteMarker) {
        this.deleteMarker = deleteMarker;
        return this;
    }

    @JsonProperty("expiration")
    public String getExpiration() {
        return expiration;
    }

    public JsHeadObjectResponse withExpiration(String expiration) {
        this.expiration = expiration;
        return this;
    }

    @JsonProperty("lastModified")
    public String getLastModified() {
        return lastModified;
    }

    public JsHeadObjectResponse withLastModified(String lastModified) {
        this.lastModified = lastModified;
        return this;
    }

    @JsonProperty("contentLength")
    public Long getContentLength() {
        return contentLength;
    }

    public JsHeadObjectResponse withContentLength(Long contentLength) {
        this.contentLength = contentLength;
        return this;
    }

    @JsonProperty("eTag")
    public String getEtag() {
        return etag;
    }

    public JsHeadObjectResponse withEtag(String etag) {
        this.etag = etag;
        return this;
    }

    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public JsHeadObjectResponse withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }

    @JsonProperty("contentDisposition")
    public String getContentDisposition() {
        return contentDisposition;
    }

    public JsHeadObjectResponse withContentDisposition(String contentDisposition) {
        this.contentDisposition = contentDisposition;
        return this;
    }

    @JsonProperty("contentEncoding")
    public String getContentEncoding() {
        return contentEncoding;
    }

    public JsHeadObjectResponse withContentEncoding(String contentEncoding) {
        this.contentEncoding = contentEncoding;
        return this;
    }

    @JsonProperty("contentLanguage")
    public String getContentLanguage() {
        return contentLanguage;
    }

    public JsHeadObjectResponse withContentLanguage(String contentLanguage) {
        this.contentLanguage = contentLanguage;
        return this;
    }

    @JsonProperty("contentType")
    public String getContentType() {
        return contentType;
    }

    public JsHeadObjectResponse withContentType(String contentType) {
        this.contentType = contentType;
        return this;
    }

    @JsonProperty("partsCount")
    public Integer getPartsCount() {
        return partsCount;
    }

    public JsHeadObjectResponse withPartsCount(Integer partsCount) {
        this.partsCount = partsCount;
        return this;
    }

    @JsonProperty("metadata")
    public Map<String, String> getMetadata() {
        return metadata;
    }

    public JsHeadObjectResponse withMetadata(Map<String, String> metadata) {
        this.metadata = metadata;
        return this;
    }

    private static String toString(Instant instant) {
        return Optional.of(instant).map(Instant::toString).orElse(null);
    }
}
