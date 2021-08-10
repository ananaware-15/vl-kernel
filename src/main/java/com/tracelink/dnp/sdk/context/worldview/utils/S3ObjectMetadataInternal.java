package com.tracelink.dnp.sdk.context.worldview.utils;

import java.util.Map;

/**
 * A POJO to store S3 object's metadata information for internal processing
 */
public class S3ObjectMetadataInternal {

    private String keyRelative;
    private String versionId;
    private Map<String, String> metadata;
    private Throwable exception;

    /**
     * Creates a new S3ObjectMetadataInternal object
     *
     * @param keyRelative keyRelative
     * @param versionId   versionId
     * @param metadata    metadata
     * @param ex          ex
     */
    public S3ObjectMetadataInternal(String keyRelative, String versionId, Map<String, String> metadata, Throwable ex) {
        this.keyRelative = keyRelative;
        this.versionId = versionId;
        this.metadata = metadata;
        this.exception = ex;
    }

    public String getKeyRelative() {
        return keyRelative;
    }

    public String getVersionId() {
        return versionId;
    }

    public Map<String, String> getMetadata() {
        return metadata;
    }

    public Throwable getException() {
        return exception;
    }
}
