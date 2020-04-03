package com.tracelink.dnp.sdk.context.worldview.result;


import com.tracelink.dnp.api.context.worldview.tldb.result.Metadata;

public class WorldviewMetadataImpl implements Metadata {

    private String schemaId;
    private int schemaVersion;
    private String primaryKey;
    private int dataVersion;
    private String indexTarget;
    private long dbTxId;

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

    @Override
    public String getSchemaId() {
        return schemaId;
    }

    @Override
    public long getSchemaVersion() {
        return schemaVersion;
    }

    @Override
    public String getPrimaryKey() {
        return primaryKey;
    }

    @Override
    public long getDataVersion() {
        return dataVersion;
    }

    @Override
    public String getIndexTarget() {
        return indexTarget;
    }

    @Override
    public long getDbTxId() {
        return dbTxId;
    }
}
