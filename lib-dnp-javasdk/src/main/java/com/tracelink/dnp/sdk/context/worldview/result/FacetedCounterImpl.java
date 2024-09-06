package com.tracelink.dnp.sdk.context.worldview.result;

import com.tracelink.dnp.api.context.worldview.tldb.result.Facet;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "FacetedCounter")
public class FacetedCounterImpl implements Facet.FacetedCounter {

    private String facetedName;
    private long matchedDocsCount;

    /**
     * Empty constructor, for JSON serialization and de-serialization.
     */
    public FacetedCounterImpl() {
    }

    /**
     * Constructor for Worldview Facet counter
     *
     * @param facetedName      name of the facet
     * @param matchedDocsCount count of all matched documents
     */
    public FacetedCounterImpl(String facetedName, long matchedDocsCount) {
        this.facetedName = facetedName;
        this.matchedDocsCount = matchedDocsCount;
    }

    @JsFunction(description = "Get the faceted name",
            parameters = {},
            returnType = @JsReturnType(type = String.class))
    @HostAccess.Export
    public String getFacetedName() {
        return facetedName;
    }

    @JsFunction(description = "Get the matched documents count",
            parameters = {},
            returnType = @JsReturnType(type = Long.class))
    @HostAccess.Export
    public long getMatchedDocsCount() {
        return matchedDocsCount;
    }
}
