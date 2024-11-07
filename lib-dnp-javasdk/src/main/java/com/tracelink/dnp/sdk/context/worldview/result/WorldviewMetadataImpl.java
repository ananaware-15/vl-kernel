package com.tracelink.dnp.sdk.context.worldview.result;

import com.tracelink.dnp.api.context.worldview.tldb.result.Metadata;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import org.graalvm.polyglot.HostAccess;

import java.util.Objects;

@JsClass(displayName = "Metadata")
public class WorldviewMetadataImpl implements Metadata {

    private String schemaId;
    private int schemaVersion;
    private String primaryKey;
    private int dataVersion;
    private String indexTarget;
    private long dbTxId;

    public WorldviewMetadataImpl() {
    }

    /**
     * Construct the document metadata with worldview document metadata
     * @param metadata document metadata
     */
    public WorldviewMetadataImpl(com.tracelink.wv.utils.common.model.misc.Metadata metadata) {
        this.schemaId = metadata.getSchemaId();
        this.schemaVersion = metadata.getSchemaVersion();
        this.primaryKey = metadata.getKey();
        this.dataVersion = metadata.getDataVersion();
        this.indexTarget = metadata.getIndexTarget();
        this.dbTxId = metadata.getDbTxId();
    }

    /**
     * Constructs a new instance of WorldviewMetadataImpl by copying the provided metadata.
     *
     * @param metadata The metadata to copy from.
     */
    public WorldviewMetadataImpl(Metadata metadata) {
        this.schemaId = metadata.getSchemaId();
        this.schemaVersion = metadata.getSchemaVersion();
        this.primaryKey = metadata.getPrimaryKey();
        this.dataVersion = metadata.getDataVersion();
        this.indexTarget = metadata.getIndexTarget();
        this.dbTxId = metadata.getDbTxId();
    }

    @JsFunction(description = "Schema ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Schema ID"))
    @HostAccess.Export
    @Override
    public String getSchemaId() {
        return schemaId;
    }

    @JsFunction(description = "Schema version",
            parameters = {},
            returnType = @JsReturnType(type = Integer.class, description = "Schema version"))
    @HostAccess.Export
    @Override
    public int getSchemaVersion() {
        return schemaVersion;
    }

    @JsFunction(description = "Primary key",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Primary key"))
    @HostAccess.Export
    @Override
    public String getPrimaryKey() {
        return primaryKey;
    }

    @JsFunction(description = "Data version",
            parameters = {},
            returnType = @JsReturnType(type = Integer.class, description = "Data version"))
    @HostAccess.Export
    @Override
    public int getDataVersion() {
        return dataVersion;
    }

    @JsFunction(description = "Index target",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Index target"))
    @HostAccess.Export
    @Override
    public String getIndexTarget() {
        return indexTarget;
    }

    @JsFunction(description = "DB TX ID",
            parameters = {},
            returnType = @JsReturnType(type = Integer.class, description = "DB TX ID"))
    @HostAccess.Export
    @Override
    public long getDbTxId() {
        return dbTxId;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof WorldviewMetadataImpl)) {
            return false;
        }
        WorldviewMetadataImpl that = (WorldviewMetadataImpl) obj;
        return schemaVersion == that.schemaVersion
                && dataVersion == that.dataVersion
                && dbTxId == that.dbTxId
                && Objects.equals(schemaId, that.schemaId)
                && Objects.equals(primaryKey, that.primaryKey)
                && Objects.equals(indexTarget, that.indexTarget);
    }

    @Override
    public int hashCode() {
        return Objects.hash(schemaId, schemaVersion, primaryKey, dataVersion, indexTarget, dbTxId);
    }
}
