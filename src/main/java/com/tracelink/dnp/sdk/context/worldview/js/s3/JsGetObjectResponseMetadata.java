package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.time.Instant;
import java.util.Optional;

@JsClass(displayName = "S3GetObjectResponseMetadata",
        description = "Metadata about an object in S3")
public class JsGetObjectResponseMetadata {
    private Boolean deleteMarker;
    private String acceptRanges;
    private String expiration;
    private String restore;
    private String lastModified;
    private Long contentLength;
    private String etag;
    private String versionId;
    private String cacheControl;
    private String contentDisposition;
    private String contentEncoding;
    private String contentLanguage;
    private String contentRange;
    private String contentType;
    private String expires;

    /**
     * Build a new JsGetObjectResponseMetadata from an AWS response.
     *
     * @param getObjectResponse - AWS response
     * @return new JsGetObjectResponseMetadata
     */
    public static JsGetObjectResponseMetadata fromAwsResponse(GetObjectResponse getObjectResponse) {
        return new JsGetObjectResponseMetadata()
                .withDeleteMarker(getObjectResponse.deleteMarker())
                .withAcceptRanges(getObjectResponse.acceptRanges())
                .withExpiration(getObjectResponse.expiration())
                .withRestore(getObjectResponse.restore())
                .withLastModified(toString(getObjectResponse.lastModified()))
                .withContentLength(getObjectResponse.contentLength())
                .withEtag(getObjectResponse.eTag())
                .withVersionId(getObjectResponse.versionId())
                .withCacheControl(getObjectResponse.cacheControl())
                .withContentDisposition(getObjectResponse.contentDisposition())
                .withContentEncoding(getObjectResponse.contentEncoding())
                .withContentLanguage(getObjectResponse.contentLanguage())
                .withContentRange(getObjectResponse.contentRange())
                .withContentType(getObjectResponse.contentType())
                .withExpires(toString(getObjectResponse.expires()));
    }

    @JsonProperty("deleteMarker")
    public Boolean getDeleteMarker() {
        return deleteMarker;
    }

    public void setDeleteMarker(Boolean deleteMarker) {
        this.deleteMarker = deleteMarker;
    }

    public JsGetObjectResponseMetadata withDeleteMarker(Boolean deleteMarker) {
        this.deleteMarker = deleteMarker;
        return this;
    }

    @JsonProperty("acceptRanges")
    public String getAcceptRanges() {
        return acceptRanges;
    }

    public void setAcceptRanges(String acceptRanges) {
        this.acceptRanges = acceptRanges;
    }

    public JsGetObjectResponseMetadata withAcceptRanges(String acceptRanges) {
        this.acceptRanges = acceptRanges;
        return this;
    }

    @JsonProperty("expiration")
    public String getExpiration() {
        return expiration;
    }

    public void setExpiration(String expiration) {
        this.expiration = expiration;
    }

    public JsGetObjectResponseMetadata withExpiration(String expiration) {
        this.expiration = expiration;
        return this;
    }

    @JsonProperty("restore")
    public String getRestore() {
        return restore;
    }

    public void setRestore(String restore) {
        this.restore = restore;
    }

    public JsGetObjectResponseMetadata withRestore(String restore) {
        this.restore = restore;
        return this;
    }

    @JsonProperty("lastModified")
    public String getLastModified() {
        return lastModified;
    }

    public void setLastModified(String lastModified) {
        this.lastModified = lastModified;
    }

    public JsGetObjectResponseMetadata withLastModified(String lastModified) {
        this.lastModified = lastModified;
        return this;
    }

    @JsonProperty("contentLength")
    public Long getContentLength() {
        return contentLength;
    }

    public void setContentLength(Long contentLength) {
        this.contentLength = contentLength;
    }

    public JsGetObjectResponseMetadata withContentLength(Long contentLength) {
        this.contentLength = contentLength;
        return this;
    }

    @JsonProperty("eTag")
    public String getEtag() {
        return etag;
    }

    public void setEtag(String etag) {
        this.etag = etag;
    }

    public JsGetObjectResponseMetadata withEtag(String etag) {
        this.etag = etag;
        return this;
    }

    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public void setVersionId(String versionId) {
        this.versionId = versionId;
    }

    public JsGetObjectResponseMetadata withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }

    @JsonProperty("cacheControl")
    public String getCacheControl() {
        return cacheControl;
    }

    public void setCacheControl(String cacheControl) {
        this.cacheControl = cacheControl;
    }

    public JsGetObjectResponseMetadata withCacheControl(String cacheControl) {
        this.cacheControl = cacheControl;
        return this;
    }

    @JsonProperty("contentDisposition")
    public String getContentDisposition() {
        return contentDisposition;
    }

    public void setContentDisposition(String contentDisposition) {
        this.contentDisposition = contentDisposition;
    }

    public JsGetObjectResponseMetadata withContentDisposition(String contentDisposition) {
        this.contentDisposition = contentDisposition;
        return this;
    }

    @JsonProperty("contentEncoding")
    public String getContentEncoding() {
        return contentEncoding;
    }

    public void setContentEncoding(String contentEncoding) {
        this.contentEncoding = contentEncoding;
    }

    public JsGetObjectResponseMetadata withContentEncoding(String contentEncoding) {
        this.contentEncoding = contentEncoding;
        return this;
    }

    @JsonProperty("contentLanguage")
    public String getContentLanguage() {
        return contentLanguage;
    }

    public void setContentLanguage(String contentLanguage) {
        this.contentLanguage = contentLanguage;
    }

    public JsGetObjectResponseMetadata withContentLanguage(String contentLanguage) {
        this.contentLanguage = contentLanguage;
        return this;
    }

    @JsonProperty("contentRange")
    public String getContentRange() {
        return contentRange;
    }

    public void setContentRange(String contentRange) {
        this.contentRange = contentRange;
    }

    public JsGetObjectResponseMetadata withContentRange(String contentRange) {
        this.contentRange = contentRange;
        return this;
    }

    @JsonProperty("contentType")
    public String getContentType() {
        return contentType;
    }

    public void setContentType(String contentType) {
        this.contentType = contentType;
    }

    public JsGetObjectResponseMetadata withContentType(String contentType) {
        this.contentType = contentType;
        return this;
    }

    @JsonProperty("expires")
    public String getExpires() {
        return expires;
    }

    public void setExpires(String expires) {
        this.expires = expires;
    }

    public JsGetObjectResponseMetadata withExpires(String expires) {
        this.expires = expires;
        return this;
    }

    private static String toString(Instant instant) {
        return Optional.ofNullable(instant).map(Instant::toString).orElse(null);
    }
}
