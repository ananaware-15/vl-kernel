package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResultEntry;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Default implementation of the extensible write result contract.
 */
@JsClass(displayName = "ExtensibleWriteResult")
public class ExtensibleWriteResultImpl implements WriteResult {
    @JsonDeserialize(as = ExtensibleWriteResultEntryImpl.class)
    private List<WriteResultEntry> response;
    private Map<String, Object> responseMetadata;

    /**
     * Creates an empty extensible write result.
     */
    public ExtensibleWriteResultImpl() {
        this.response = new ArrayList<>();
        this.responseMetadata = new HashMap<>();
    }

    /**
     * Gets the write response entries produced by the extensible provider.
     *
     * @return the write response entries
     */
    @JsProperty(type = WriteResultEntry.class,
            isArray = true,
            name = "response",
            description = "Write response entries")
    @JsonGetter("response")
    @HostAccess.Export
    @Override
    public List<WriteResultEntry> response() {
        return response;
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
