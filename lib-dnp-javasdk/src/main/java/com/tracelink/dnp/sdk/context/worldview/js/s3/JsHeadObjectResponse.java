package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;

@JsClass(displayName = "S3HeadObjectResponse", description = "")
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

    @JsProperty(type = Boolean.class,
            name = "deleteMarker",
            description = "Specifies whether the versioned object that was deleted was a delete marker.")
    @JsonProperty("deleteMarker")
    public Boolean getDeleteMarker() {
        return deleteMarker;
    }

    public JsHeadObjectResponse withDeleteMarker(Boolean deleteMarker) {
        this.deleteMarker = deleteMarker;
        return this;
    }

    @JsProperty(type = String.class, name = "expiration", description = "The object expiration.")
    @JsonProperty("expiration")
    public String getExpiration() {
        return expiration;
    }

    public JsHeadObjectResponse withExpiration(String expiration) {
        this.expiration = expiration;
        return this;
    }

    @JsProperty(type = String.class, name = "lastModified", description = "Date and time the object was last modified")
    @JsonProperty("lastModified")
    public String getLastModified() {
        return lastModified;
    }

    public JsHeadObjectResponse withLastModified(String lastModified) {
        this.lastModified = lastModified;
        return this;
    }

    @JsProperty(type = Long.class, name = "contentLength",
            description = "Size of the object in bytes.")
    @JsonProperty("contentLength")
    public Long getContentLength() {
        return contentLength;
    }

    public JsHeadObjectResponse withContentLength(Long contentLength) {
        this.contentLength = contentLength;
        return this;
    }

    @JsProperty(type = String.class, name = "eTag",
            description = "The entity tag of the object.")
    @JsonProperty("eTag")
    public String getEtag() {
        return etag;
    }

    public JsHeadObjectResponse withEtag(String etag) {
        this.etag = etag;
        return this;
    }

    @JsProperty(type = String.class, name = "versionId",
            description = "Version ID of an object")
    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public JsHeadObjectResponse withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }

    @JsProperty(type = String.class, name = "contentDisposition",
            description = "Specifies presentational information for the object.")
    @JsonProperty("contentDisposition")
    public String getContentDisposition() {
        return contentDisposition;
    }

    public JsHeadObjectResponse withContentDisposition(String contentDisposition) {
        this.contentDisposition = contentDisposition;
        return this;
    }

    @JsProperty(type = String.class, name = "contentEncoding",
            description = "Specifies the content encoding of the object.")
    @JsonProperty("contentEncoding")
    public String getContentEncoding() {
        return contentEncoding;
    }

    public JsHeadObjectResponse withContentEncoding(String contentEncoding) {
        this.contentEncoding = contentEncoding;
        return this;
    }

    @JsProperty(type = String.class, name = "contentLanguage",
            description = "Specifies the content language of the object.")
    @JsonProperty("contentLanguage")
    public String getContentLanguage() {
        return contentLanguage;
    }

    public JsHeadObjectResponse withContentLanguage(String contentLanguage) {
        this.contentLanguage = contentLanguage;
        return this;
    }

    @JsProperty(type = String.class, name = "contentType",
            description = "Specifies the content type of the object.")
    @JsonProperty("contentType")
    public String getContentType() {
        return contentType;
    }

    public JsHeadObjectResponse withContentType(String contentType) {
        this.contentType = contentType;
        return this;
    }

    @JsProperty(type = Integer.class, name = "partsCount",
            description = "The count of parts this object has.")
    @JsonProperty("partsCount")
    public Integer getPartsCount() {
        return partsCount;
    }

    public JsHeadObjectResponse withPartsCount(Integer partsCount) {
        this.partsCount = partsCount;
        return this;
    }

    @JsProperty(type = GenericTLObject.class, name = "metadata",
            description = "A map of metadata associated with the object.")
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
