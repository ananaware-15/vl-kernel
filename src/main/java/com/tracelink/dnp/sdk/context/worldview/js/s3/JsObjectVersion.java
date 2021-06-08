package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.Owner;

import java.time.Instant;
import java.util.Optional;

@JsClass(displayName = "S3ListObjectVersionResponse",
        description = "Summary information about an object version in an S3 bucket")
public class JsObjectVersion {

    private String key;
    private String lastModified;
    private String etag;
    private Long size;
    private String storageClass;
    private String ownerId;
    private String ownerDisplayName;
    private Boolean isLatest;
    private String versionId;

    /**
     * Build a new JsObjectVersion from an AWS response.
     *
     * @param objectVersion - AWS object version
     * @return new JsListObject
     */
    public static JsObjectVersion fromAwsResponse(ObjectVersion objectVersion) {
        return new JsObjectVersion()
                .withKey(objectVersion.key())
                .withLastModified(toString(objectVersion.lastModified()))
                .withEtag(objectVersion.eTag())
                .withSize(objectVersion.size())
                .withStorageClass(objectVersion.storageClassAsString())
                .withOwnerId(ownerId(objectVersion.owner()))
                .withOwnerDisplayName(ownerName(objectVersion.owner()))
                .withIsLatest(objectVersion.isLatest())
                .withVersionId(objectVersion.versionId());
    }

    @JsonProperty("key")
    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public JsObjectVersion withKey(String key) {
        this.key = key;
        return this;
    }

    @JsonProperty("lastModified")
    public String getLastModified() {
        return lastModified;
    }

    public void setLastModified(String lastModified) {
        this.lastModified = lastModified;
    }

    public JsObjectVersion withLastModified(String lastModified) {
        this.lastModified = lastModified;
        return this;
    }

    @JsonProperty("eTag")
    public String getEtag() {
        return etag;
    }

    public void setEtag(String etag) {
        this.etag = etag;
    }

    public JsObjectVersion withEtag(String etag) {
        this.etag = etag;
        return this;
    }

    @JsonProperty("size")
    public Long getSize() {
        return size;
    }

    public void setSize(Long size) {
        this.size = size;
    }

    public JsObjectVersion withSize(Long size) {
        this.size = size;
        return this;
    }

    @JsonProperty("storageClass")
    public String getStorageClass() {
        return storageClass;
    }

    public void setStorageClass(String storageClass) {
        this.storageClass = storageClass;
    }

    public JsObjectVersion withStorageClass(String storageClass) {
        this.storageClass = storageClass;
        return this;
    }

    @JsonProperty("ownerId")
    public String getOwnerId() {
        return ownerId;
    }

    public void setOwnerId(String ownerId) {
        this.ownerId = ownerId;
    }

    public JsObjectVersion withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    @JsonProperty("ownerDisplayName")
    public String getOwnerDisplayName() {
        return ownerDisplayName;
    }

    public void setOwnerDisplayName(String ownerDisplayName) {
        this.ownerDisplayName = ownerDisplayName;
    }

    public JsObjectVersion withOwnerDisplayName(String ownerDisplayName) {
        this.ownerDisplayName = ownerDisplayName;
        return this;
    }

    @JsonProperty("isLatest")
    public Boolean getIsLatest() {
        return isLatest;
    }

    public void setIsLatest(Boolean isLatest) {
        this.isLatest = isLatest;
    }

    public JsObjectVersion withIsLatest(Boolean isLatest) {
        this.isLatest = isLatest;
        return this;
    }

    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public void setVersionId(String versionId) {
        this.versionId = versionId;
    }

    public JsObjectVersion withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }

    private static String toString(Instant instant) {
        return Optional.of(instant).map(Instant::toString).orElse(null);
    }

    private static String ownerId(Owner owner) {
        return Optional.ofNullable(owner).map(Owner::id).orElse(null);
    }

    private static String ownerName(Owner owner) {
        return Optional.ofNullable(owner).map(Owner::displayName).orElse(null);
    }
}
