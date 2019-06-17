package com.tracelink.tde.sdk.database.result;

import com.tracelink.tde.api.database.result.ReadResultEntry;

import java.util.Optional;

public class WorldviewReadResultEntryImpl implements ReadResultEntry {

    private String primaryKey;
    private String payload;
    private String metadata;

    /**
     * Construct the read result entry with worldview read result entry
     * @param entry worldview read result entry
     */
    public WorldviewReadResultEntryImpl(com.tracelink.wv.client.result.ReadResultEntry entry) {
        this.primaryKey = entry.primaryKey().orElse(null);
        this.payload = entry.getPayload().orElse(null);
        this.metadata = entry.getMetadata().orElse(null);
    }

    @Override
    public Optional<String> primaryKey() {
        return Optional.ofNullable(primaryKey);
    }

    @Override
    public Optional<String> paylod() {
        return Optional.ofNullable(payload);
    }

    @Override
    public Optional<String> metadata() {
        return Optional.ofNullable(metadata);
    }
}
