package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.functional.Try;

import java.util.List;
import java.util.Map;

@JsClass(displayName = "S3Options", description = "")
public class JsS3Options {
    private Map<String, String> metadataForUnmodeledObject;
    private int maxKeysToList;
    private String customFilenameForDownload;
    private String versionId;
    private List<String> versionIds;
    private String keyMarker;
    private String versionIdMarker;
    private boolean enableOptimisticLocking = false;

    /**
     * @param json the jason  to be converted.
     * @return a S3Options object.
     */
    public static S3Options toS3Options(TLJsonObject json) {
        return Try.ofNullable(json).flatMap(obj -> obj.mapTo(S3Options.class)).getOrElseGet(ex -> null);
    }

    @JsProperty(type = GenericTLObject.class,
            name = "metadataForUnmodeledObject",
            description = "The metadataForUnmodeledObject.")
    @JsonProperty("metadataForUnmodeledObject")
    public Map<String, String> getMetadataForUnmodeledObject() {
        return metadataForUnmodeledObject;
    }

    public JsS3Options withMetadataForUnmodeledObject(Map<String, String> metadataForUnmodeledObject) {
        this.metadataForUnmodeledObject = metadataForUnmodeledObject;
        return this;
    }

    @JsProperty(type = Integer.class,
            name = "maxKeysToList",
            description = "The maxKeysToList.")
    @JsonProperty("maxKeysToList")
    public int getMaxKeysToList() {
        return maxKeysToList;
    }

    public JsS3Options withMaxKeysToList(int maxKeysToList) {
        this.maxKeysToList = maxKeysToList;
        return this;
    }

    @JsProperty(type = String.class,
            name = "customFilenameForDownload",
            description = "Custom filename to be set for the file when downloaded using presigned url.")
    @JsonProperty("customFilenameForDownload")
    public String getCustomFilenameForDownload() {
        return customFilenameForDownload;
    }

    public JsS3Options withCustomFilenameForDownload(String customFilenameForDownload) {
        this.customFilenameForDownload = customFilenameForDownload;
        return this;
    }

    @JsProperty(type = String.class,
            name = "versionId",
            description = "versionId of an object to be passed when dealing with versioned objects.")
    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public JsS3Options withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }

    @JsProperty(type = GenericTLObject.class,
            name = "versionIds",
            description = "versionIds of objects to be passed when dealing with versioned objects.")
    @JsonProperty("versionIds")
    public List<String> getVersionIds() {
        return versionIds;
    }

    public JsS3Options withVersionIds(List<String> versionIds) {
        this.versionIds = versionIds;
        return this;
    }

    @JsProperty(type = String.class,
            name = "keyMarker",
            description = "the keyRelative to start listing from in listObjectVersions API.")
    @JsonProperty("keyMarker")
    public String getKeyMarker() {
        return keyMarker;
    }

    public JsS3Options withKeyMarker(String keyMarker) {
        this.keyMarker = keyMarker;
        return this;
    }

    @JsProperty(type = String.class,
            name = "versionIdMarker",
            description = "the versionId to start listing from in listObjectVersions API.")
    @JsonProperty("versionIdMarker")
    public String getVersionIdMarker() {
        return versionIdMarker;
    }

    public JsS3Options withVersionIdMarker(String versionIdMarker) {
        this.versionIdMarker = versionIdMarker;
        return this;
    }

    @JsProperty(type = Boolean.class,
            name = "enableOptimisticLocking",
            description = "Enabling S3 Optimistic Locking protects S3 write transactions against concurrent updates")
    @JsonProperty("enableOptimisticLocking")
    public boolean getEnableOptimisticLocking() {
        return enableOptimisticLocking;
    }

    public JsS3Options withEnableOptimisticLocking(boolean enableOptimisticLocking) {
        this.enableOptimisticLocking = enableOptimisticLocking;
        return this;
    }
}
