package com.tracelink.tde.sdk.database.result;

import com.tracelink.tde.api.database.result.WriteResultEntry;

public class WriteResultEntryImp implements WriteResultEntry {

    String primaryKey;
    String payload;

    /**
     * Constructor.
     * Create an instance of WriteResultEntryImp from com.tracelink.wv.client.result.WriteResult WriteResultEntry.
     *
     * @param writeResultEntry a writeResultEntry to be translated into WriteResultEntryImp
     */
    public WriteResultEntryImp(com.tracelink.wv.client.result.WriteResultEntry writeResultEntry) {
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
