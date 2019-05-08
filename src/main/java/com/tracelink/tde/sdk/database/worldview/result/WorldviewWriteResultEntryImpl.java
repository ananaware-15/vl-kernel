package com.tracelink.tde.sdk.database.worldview.result;

import com.tracelink.tde.api.database.result.WriteResultEntry;

public class WorldviewWriteResultEntryImpl implements WriteResultEntry {

    String primaryKey;
    String payload;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImpl from com.tracelink.wv.client.result.WriteResult WriteResultEntry.
     *
     * @param writeResultEntry a writeResultEntry to be translated into WriteResultEntryImpl
     */
    public WorldviewWriteResultEntryImpl(com.tracelink.wv.client.result.WriteResultEntry writeResultEntry) {
        primaryKey = writeResultEntry.getPk();
        payload = writeResultEntry.getDoc();
    }

    @Override
    public String primaryKey() {
        return primaryKey;
    }

    @Override
    public String payload() {
        return payload;
    }
}
