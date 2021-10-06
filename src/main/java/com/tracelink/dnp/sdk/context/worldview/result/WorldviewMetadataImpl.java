package com.tracelink.dnp.sdk.context.worldview.result;


import com.tracelink.dnp.api.context.worldview.tldb.result.Metadata;
import org.graalvm.polyglot.HostAccess;

import java.util.Objects;

public class WorldviewMetadataImpl implements Metadata {

    private String schemaId;
    private int schemaVersion;
    private String primaryKey;
    private int dataVersion;
    private String indexTarget;
    private long dbTxId;

    public WorldviewMetadataImpl() {}

    /**
     * Construct the document metadata with worldview document metadata
     * @param metadata document metadata
     */
    public WorldviewMetadataImpl(com.tracelink.wv.common.model.misc.Metadata metadata) {
        this.schemaId = metadata.getSchemaId();
        this.schemaVersion = metadata.getSchemaVersion();
        this.primaryKey = metadata.getKey();
        this.dataVersion = metadata.getDataVersion();
        this.indexTarget = metadata.getIndexTarget();
        this.dbTxId = metadata.getDbTxId();
    }

    @HostAccess.Export
    @Override
    public String getSchemaId() {
        return schemaId;
    }

    @HostAccess.Export
    @Override
    public int getSchemaVersion() {
        return schemaVersion;
    }

    @HostAccess.Export
    @Override
    public String getPrimaryKey() {
        return primaryKey;
    }

    @HostAccess.Export
    @Override
    public int getDataVersion() {
        return dataVersion;
    }

    @HostAccess.Export
    @Override
    public String getIndexTarget() {
        return indexTarget;
    }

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
