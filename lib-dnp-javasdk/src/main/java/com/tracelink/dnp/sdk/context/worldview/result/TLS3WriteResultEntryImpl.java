package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResultEntry;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "TLS3WriteResultEntry")
public class TLS3WriteResultEntryImpl implements WriteResultEntry {
    private final String id;
    private final String s3ETag;
    private final String s3VersionId;

    /**
     * Construct TLS3WriteResultEntryImpl.
     *
     * @param id          - Object ID
     * @param s3ETag      - S3 eTag
     * @param s3VersionId - S3 version ID
     */
    public TLS3WriteResultEntryImpl(String id, String s3ETag, String s3VersionId) {
        this.id = id;
        this.s3ETag = s3ETag;
        this.s3VersionId = s3VersionId;
    }

    @JsProperty(type = String.class,
            name = "id",
            description = "Entry object ID")
    @JsonGetter("id")
    @HostAccess.Export
    @Override
    public String id() {
        return this.id;
    }

    @JsProperty(type = String.class,
            name = "s3ETag",
            description = "Entry S3 eTag")
    @JsonGetter("s3ETag")
    @HostAccess.Export
    @Override
    public String s3ETag() {
        return this.s3ETag;
    }

    @JsProperty(type = String.class,
            name = "s3VersionId",
            description = "Entry S3 version ID")
    @JsonGetter("s3VersionId")
    @HostAccess.Export
    @Override
    public String s3VersionId() {
        return this.s3VersionId;
    }

    @Override
    public String toString() {
        return "TLS3WriteResultEntryImpl{"
                + "id='" + id + '\''
                + ", s3ETag='" + s3ETag + '\''
                + ", s3VersionId='" + s3VersionId + '\''
                + '}';
    }
}
