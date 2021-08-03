package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import software.amazon.awssdk.services.s3.model.DeleteMarkerEntry;
import software.amazon.awssdk.services.s3.model.Owner;

import java.time.Instant;
import java.util.Optional;

@JsClass(displayName = "S3DeleteMarkerEntry",
        description = "The JS equivalent of S3 DeleteMarkerEntry")
public class JsDeleteMarkerEntry {

    private String key;
    private String lastModified;
    private String ownerId;
    private String ownerDisplayName;
    private Boolean isLatest;
    private String versionId;

    /**
     * Build a new JsObjectVersion from an AWS response.
     *
     * @param deleteMarkerEntry - AWS deleteMarkerEntry object
     * @return new JsListObject
     */
    public static JsDeleteMarkerEntry fromAwsResponse(DeleteMarkerEntry deleteMarkerEntry) {
        return new JsDeleteMarkerEntry()
                .withKey(deleteMarkerEntry.key())
                .withLastModified(toString(deleteMarkerEntry.lastModified()))
                .withOwnerId(ownerId(deleteMarkerEntry.owner()))
                .withOwnerDisplayName(ownerName(deleteMarkerEntry.owner()))
                .withIsLatest(deleteMarkerEntry.isLatest())
                .withVersionId(deleteMarkerEntry.versionId());
    }

    @JsProperty(type = String.class, name = "key", description = "The key relative of the object")
    @JsonProperty("key")
    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public JsDeleteMarkerEntry withKey(String key) {
        this.key = key;
        return this;
    }

    @JsProperty(type = String.class, name = "lastModified", description = "Date and time the object was last modified")
    @JsonProperty("lastModified")
    public String getLastModified() {
        return lastModified;
    }

    public void setLastModified(String lastModified) {
        this.lastModified = lastModified;
    }

    public JsDeleteMarkerEntry withLastModified(String lastModified) {
        this.lastModified = lastModified;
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

    public JsDeleteMarkerEntry withOwnerId(String ownerId) {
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

    public JsDeleteMarkerEntry withOwnerDisplayName(String ownerDisplayName) {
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

    public JsDeleteMarkerEntry withIsLatest(Boolean isLatest) {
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

    public JsDeleteMarkerEntry withVersionId(String versionId) {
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
