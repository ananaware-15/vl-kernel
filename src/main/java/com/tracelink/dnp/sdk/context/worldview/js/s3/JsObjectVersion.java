package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.Owner;

import java.time.Instant;
import java.util.Optional;

@JsClass(displayName = "JsObjectVersion",
        description = "The JS equivalent of S3 ObjectVersion")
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

    @JsProperty(type = String.class, name = "key",
            description = "Key Relative of the object.")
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

    @JsProperty(type = String.class, name = "lastModified",
            description = "Date and time the object was last modified.")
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

    @JsProperty(type = String.class, name = "eTag",
            description = "The entity tag of the object.")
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

    @JsProperty(type = Long.class, name = "size",
            description = "Size of the object in bytes.")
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

    @JsProperty(type = String.class, name = "storageClass",
            description = "The class of storage used to store the object.")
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

    @JsProperty(type = String.class, name = "ownerId", description = "The account that created the delete marker")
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

    @JsProperty(type = String.class, name = "ownerDisplayName",
            description = "The display name of the account that created the delete marker")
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

    @JsProperty(type = Boolean.class, name = "isLatest",
            description = "Specifies whether the object is (true) or is not (false) the latest version of an object")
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

    @JsProperty(type = String.class, name = "versionId",
            description = "Version ID of an object")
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
