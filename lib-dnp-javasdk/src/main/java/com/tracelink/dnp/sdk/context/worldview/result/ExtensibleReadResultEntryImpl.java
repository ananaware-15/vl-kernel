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
     * Sets the identifier of the document for deserialization use cases.
     *
     * @param id the document identifier
     * @return this entry
     */
    public ExtensibleReadResultEntryImpl setId(String id) {
        this.id = id;
        return this;
    }

    /**
     * Sets the serialized document payload for deserialization use cases.
     *
     * @param payload the document payload
     * @return this entry
     */
    public ExtensibleReadResultEntryImpl setPayload(String payload) {
        this.payload = payload;
        return this;
    }

    /**
     * Sets metadata associated with the document for deserialization use
     * cases.
     *
     * @param metadata the document metadata
     * @return this entry
     */
    public ExtensibleReadResultEntryImpl setMetadata(Map<String, Object> metadata) {
        this.metadata = metadata;
        return this;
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
