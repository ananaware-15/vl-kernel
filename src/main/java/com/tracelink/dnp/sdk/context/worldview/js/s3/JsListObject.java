package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import software.amazon.awssdk.services.s3.model.Owner;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.time.Instant;
import java.util.Optional;

@JsClass(displayName = "S3ListObject",
        description = "Summary information about an object in an S3 bucket")
public class JsListObject {

    private String key;
    private String lastModified;
    private String etag;
    private Long size;
    private String storageClass;
    private String ownerId;
    private String ownerDisplayName;

    /**
     * Build a new JsListObject from an AWS response.
     *
     * @param s3Object - AWS response
     * @return new JsListObject
     */
    public static JsListObject fromAwsResponse(S3Object s3Object) {
        return new JsListObject()
                .withKey(s3Object.key())
                .withLastModified(toString(s3Object.lastModified()))
                .withEtag(s3Object.eTag())
                .withSize(s3Object.size())
                .withStorageClass(s3Object.storageClassAsString())
                .withOwnerId(ownerId(s3Object.owner()))
                .withOwnerDisplayName(ownerName(s3Object.owner()));
    }

    @JsonProperty("key")
    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public JsListObject withKey(String key) {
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

    public JsListObject withLastModified(String lastModified) {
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

    public JsListObject withEtag(String etag) {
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

    public JsListObject withSize(Long size) {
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

    public JsListObject withStorageClass(String storageClass) {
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

    public JsListObject withOwnerId(String ownerId) {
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

    public JsListObject withOwnerDisplayName(String ownerDisplayName) {
        this.ownerDisplayName = ownerDisplayName;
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
