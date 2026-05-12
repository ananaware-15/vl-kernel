package com.tracelink.dnp.sdk.context.worldview.result;

import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResultEntry;

import java.util.Map;

public class ExtensibleReadResultEntryImpl implements ReadResultEntry {

    private String id;
    private String payload;
    private Map<String, Object> metadata;

    public ExtensibleReadResultEntryImpl() {
    }

    /**
     * Construct the read result entry with worldview read result entry
     *
     * @param entry worldview read result entry
     */
    public ExtensibleReadResultEntryImpl(ReadResultEntry entry) {
        this.id = entry.id();
        this.payload = entry.payload();
        this.metadata = entry.metadata();
    }

    /**
     * Returns the identifier of the document.
     *
     * @return the document identifier
     */
    @Override
    public String id() {
        return this.id;
    }

    /**
     * Returns the serialized document payload.
     *
     * @return the document payload
     */
    @Override
    public String payload() {
        return this.payload;
    }

    /**
     * Returns metadata associated with the document.
     *
     * @return document metadata
     */
    @Override
    public Map<String, Object> metadata() {
        return this.metadata;
    }
}
