package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResultEntry;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Default implementation of the extensible read result contract.
 */
@JsClass(displayName = "ExtensibleReadResult")
public class ExtensibleReadResultImpl implements ReadResult {

    @JsonDeserialize(contentAs = ExtensibleReadResultEntryImpl.class)
    private List<ReadResultEntry> documents;
    private String nextPageToken;
    private Map<String, Object> responseMetadata;

    /**
     * Creates an empty extensible read result.
     */
    public ExtensibleReadResultImpl() {
        documents = new ArrayList<>();
        responseMetadata = new HashMap<>();
    }

    /**
     * A list of documents that represents the result of reading from DB.
     *
     * @return a list of documents.
     */
    @JsProperty(type = ReadResultEntry.class,
            isArray = true,
            name = "documents",
            description = "Documents")
    @JsonGetter("documents")
    @HostAccess.Export
    @Override
    public List<ReadResultEntry> documents() {
        return documents;
    }

    /**
     * Gets the token to use for the next page of results.
     *
     * @return the next page token
     */
    @JsProperty(type = String.class,
            name = "nextPageToken",
            description = "Next Page Token")
    @JsonGetter("nextPageToken")
    @HostAccess.Export
    @Override
    public String nextPageToken() {
        return nextPageToken;
    }

    /**
     * Gets response metadata returned by the extensible provider.
     *
     * @return the response metadata
     */
    @JsProperty(type = Object.class,
            name = "responseMetadata",
            description = "Response Metadata")
    @JsonGetter("responseMetadata")
    @HostAccess.Export
    @Override
    public Map<String, Object> responseMetadata() {
        return responseMetadata;
    }
}
