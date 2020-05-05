package com.tracelink.dnp.sdk.context.worldview.result;


import com.tracelink.dnp.api.context.worldview.tldb.result.Metadata;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;

import java.util.Optional;

public class WorldviewReadResultEntryImpl implements ReadResultEntry {

    private String primaryKey;
    private String payload;
    private Metadata metadata;

    /**
     * Construct the read result entry with worldview read result entry
     * @param entry worldview read result entry
     */
    public WorldviewReadResultEntryImpl(com.tracelink.wv.client.result.ReadResultEntry entry) {
        this.primaryKey = entry.primaryKey().orElse(null);
        if (entry.getPayload().isPresent()) {
            this.payload = entry.getPayload().get();
        }
        if (entry.getMetadata().isPresent()) {
            this.metadata = new WorldviewMetadataImpl(entry.getMetadata().get());
        }
    }

    @Override
    public Optional<String> primaryKey() {
        return Optional.ofNullable(primaryKey);
    }

    @Override
    public Optional<String> payload() {
        return Optional.ofNullable(payload);
    }

    @Override
    public Optional<Metadata> metadata() {
        return Optional.ofNullable(metadata);
    }
}
