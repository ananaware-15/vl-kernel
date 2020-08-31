package com.tracelink.dnp.sdk.context.worldview.result;


import com.fasterxml.jackson.annotation.JsonGetter;
import com.tracelink.dnp.api.context.worldview.tldb.result.Metadata;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import org.graalvm.polyglot.HostAccess;

public class WorldviewWriteResultEntryImpl implements WriteResultEntry {

    String primaryKey;
    String payload;
    Metadata metadata;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from com.tracelink.wv.client.result.WriteResult WriteResultEntry.
     *
     * @param writeResultEntry a writeResultEntry to be translated into WriteResultEntryImpl
     */
    public WorldviewWriteResultEntryImpl(com.tracelink.wv.client.result.WriteResultEntry writeResultEntry) {
        primaryKey = writeResultEntry.getPrimaryKey();
        payload = writeResultEntry.getDoc();
        metadata = new WorldviewMetadataImpl(writeResultEntry.getMetadata());
    }

    @JsonGetter("primaryKey")
    @HostAccess.Export
    @Override
    public String primaryKey() {
        return primaryKey;
    }

    @JsonGetter("payload")
    @HostAccess.Export
    @Override
    public String payload() {
        return payload;
    }

    @JsonGetter("metadata")
    @HostAccess.Export
    @Override
    public Metadata metadata() {
        return metadata;
    }
}
