package com.tracelink.tde.sdk.database.result;

import com.tracelink.tde.api.database.result.ReadResultEntry;

public class WorldviewReadResultEntryImpl implements ReadResultEntry {

    private String payload;
    private String metadata;

    public WorldviewReadResultEntryImpl(com.tracelink.wv.client.result.ReadResultEntry entry) {
        this.payload = entry.getPayload();
        this.metadata = entry.getMetadata();
    }

    @Override
    public String paylod() {
        return payload;
    }

    @Override
    public String metadata() {
        return metadata;
    }
}
