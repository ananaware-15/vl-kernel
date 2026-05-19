package com.tracelink.dnp.sdk.context.worldview.result;

import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResultEntry;

import java.util.Map;

public class ExtensibleWriteResultEntryImpl implements WriteResultEntry {

    private String id;
    private String payload;
    private Map<String, Object> metadata;

    public ExtensibleWriteResultEntryImpl() {
    }

    /**
     * Construct the read result entry with worldview read result entry
     *
     * @param entry worldview read result entry
     */
    public ExtensibleWriteResultEntryImpl(WriteResultEntry entry) {
        this.id = entry.id();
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
     * Returns metadata associated with the document.
     *
     * @return document metadata
     */
    @Override
    public Map<String, Object> metadata() {
        return this.metadata;
    }
}
