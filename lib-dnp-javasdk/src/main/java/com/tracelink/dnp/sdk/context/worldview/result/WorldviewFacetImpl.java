package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.tracelink.dnp.api.context.worldview.tldb.result.Facet;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.wv.client.result.FacetedResult;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@JsClass(displayName = "Facet")
public class WorldviewFacetImpl implements Facet {

    private String indexName;

    private List<String> path;

    private long matchedDocsCount;

    private long childFacetsCount;

    @JsonDeserialize(contentAs = FacetedCounterImpl.class)
    private List<FacetedCounter> childFacets;

    public WorldviewFacetImpl() {}

    /**
     * Constructor for Worldview Facet
     * @param worldviewFacetedResult faceted result from worldview client
     */
    public WorldviewFacetImpl(FacetedResult worldviewFacetedResult) {
        this.indexName = worldviewFacetedResult.getIndexName();
        this.path = worldviewFacetedResult.getPath();
        this.matchedDocsCount = worldviewFacetedResult.getMatchedDocsCount();

        if (worldviewFacetedResult.getChildFacets() != null) {
            this.childFacets = worldviewFacetedResult.getChildFacets().stream()
                    .map(facet -> new FacetedCounterImpl(facet.getFacetedName(), facet.getMatchedDocsCount()))
                    .collect(Collectors.toList());
        } else {
            this.childFacets = new ArrayList<>();
        }
        this.childFacetsCount = worldviewFacetedResult.getChildFacetsCount();
    }

    /**
     * Constructs a new WorldviewFacetImpl object from a given Facet object.
     *
     * @param facet The Facet object to be used for constructing the new object.
     */
    public WorldviewFacetImpl(Facet facet) {
        this.indexName = facet.getIndexName();
        this.path = facet.getPath();
        this.matchedDocsCount = facet.getMatchedDocsCount();

        if (facet.getChildFacets() != null) {
            this.childFacets = facet.getChildFacets().stream()
                    .map(f -> new FacetedCounterImpl(f.getFacetedName(), f.getMatchedDocsCount()))
                    .collect(Collectors.toList());
        } else {
            this.childFacets = new ArrayList<>();
        }
        this.childFacetsCount = facet.getChildFacetsCount();
    }

    @JsFunction(description = "Get the index name",
            parameters = {},
            returnType = @JsReturnType(type = String.class))
    @HostAccess.Export
    @Override
    public String getIndexName() {
        return indexName;
    }

    @JsFunction(description = "Get the paths",
            parameters = {},
            returnType = @JsReturnType(type = String.class, isArray = true))
    @HostAccess.Export
    @Override
    public List<String> getPath() {
        return path;
    }

    @JsFunction(description = "Get the matched documents count",
            parameters = {},
            returnType = @JsReturnType(type = Integer.class))
    @HostAccess.Export
    @Override
    public long getMatchedDocsCount() {
        return matchedDocsCount;
    }

    @JsFunction(description = "Get the child facets count",
            parameters = {},
            returnType = @JsReturnType(type = Integer.class))
    @HostAccess.Export
    @Override
    public long getChildFacetsCount() {
        return childFacetsCount;
    }

    @JsFunction(description = "Get the child facets",
            parameters = {},
            returnType = @JsReturnType(type = FacetedCounterImpl.class, isArray = true))
    @HostAccess.Export
    @Override
    public List<FacetedCounter> getChildFacets() {
        return childFacets;
    }
}
